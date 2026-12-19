# Radar BR — Spec de design

**Status:** proposta para revisão · **Data:** 2026-12-19 · **Dono:** você

Plataforma de dados agêntica sobre dados públicos brasileiros. Um lakehouse Databricks
(medallion bronze/silver/gold) ingere Banco Central, IBGE e Portal da Transparência; times de
agentes CrewAI, atrás de um gateway LiteLLM, **constroem**, **consertam** e **consultam** esse
lakehouse sob guardrails, com tracing e avaliação contínua.

---

## 1. Objetivos

1. **Engenharia de dados de nível de produção:** ingestão incremental e idempotente, contratos de
   dados como fonte única da verdade, Spark Declarative Pipelines com Auto Loader, Auto CDC
   (SCD1 e SCD2), expectations derivadas dos contratos, Unity Catalog.
2. **Engenharia de IA moderna, ponta a ponta:** multi-agente (Crews + Flows), roteamento de
   modelos com fallback e orçamento, saída estruturada, tool calling, RAG híbrido, camada
   semântica, MCP (servidor e cliente), memória, human-in-the-loop, guardrails de entrada,
   saída e ferramenta, tracing, avaliação com LLM-as-judge e gate de CI.
3. **Engenharia de software exemplar:** TDD, arquitetura hexagonal (portas e adaptadores),
   tudo roda local sem nuvem (`RADAR_MODE=local`), CI/CD com Declarative Automation Bundles.

## 2. Não-objetivos

- Não é um produto de BI; o front é uma demo (Databricks App em Streamlit).
- Não faz streaming sub-segundo; as fontes publicam no máximo diariamente.
- Agentes **nunca** escrevem em produção diretamente: geram PRs, patches e propostas.
- Não treina nem faz fine-tuning de modelos.

## 3. Personas e casos de uso

| Persona | Caso de uso | Componente |
|---|---|---|
| Analista | "Qual foi o juro real ex-post médio em 2024?" | **AnalystFlow** (text-to-SQL + camada semântica + RAG) |
| Engenheiro de dados | "Adicione a série 4389 (CDI anual) e a API X" | **OnboardingFlow** (perfila, gera contrato e pipeline, valida, pede aprovação) |
| Plantão | Update do pipeline falhou às 3h | **HealingFlow** (diagnostica, classifica, propõe correção) |
| Outro agente (Claude, IDE) | Consultar o lakehouse via ferramenta | **Servidor MCP** |

## 4. Arquitetura

```
Fontes públicas ──► Ingestão (async, rate-limit, watermarks) ──► Landing (UC Volume, JSONL Hive)
                                                                         │ Auto Loader
                                       contratos/*.yaml ──expectations──►▼
                                                     bronze_* (streaming tables, _rescued_data)
                                                                         │ Auto CDC SCD1/SCD2
                                                     silver_* (tipado, deduplicado, histórico)
                                                                         │ modelos SQL (sqlglot)
                                                     gold_* (fatos e métricas) + catalog_docs
                                                                         │
           ┌────────────────────────── Portas (hexagonal) ───────────────┴──────────────┐
           │ Warehouse: DuckDB | Databricks SQL    Retriever: BM25+hash | Vector Search  │
           │ LLM: LiteLLM Router (fast/reasoning/code) | FakeLLM                         │
           └──────┬────────────────────────┬─────────────────────────┬──────────────────┘
            AnalystFlow             OnboardingFlow             HealingFlow        MCP server
                 └──────── guardrails · MLflow tracing · custo · evals ──────────┘
            Model Serving (ResponsesAgent) ◄── Databricks App (chat)
```

### 4.1 Princípios

- **Portas e adaptadores.** Toda dependência externa (HTTP, warehouse, LLM, retriever, vector
  store) é uma `Protocol`. Cada porta tem um adaptador local e um Databricks. Testes usam o local.
- **Contrato primeiro.** `contracts/*.yaml` gera: schema esperado, expectations do pipeline,
  detecção de drift, documentos do RAG e classificação de PII.
- **SQL escrito uma vez.** Modelos silver/gold são SQL no dialeto DuckDB, versionados em
  `models/`, testados localmente e transpilados com `sqlglot` para Databricks no pipeline.
- **Agentes propõem, humanos dispõem.** Ações com efeito (escrever arquivo de pipeline, mudar
  contrato, abrir PR) passam por `@human_feedback` ou `tools_requiring_approval`.

## 5. Camada de dados

### 5.1 Fontes (config/sources.yaml)

| Fonte | Entidades | Particularidades que o código trata |
|---|---|---|
| BCB SGS | 8 séries (432, 11, 12, 1, 433, 13522, 24363, 24369) | janelas de no máx. **10 anos** por chamada; 404 = janela vazia; revisão retroativa → lookback de **120 dias** |
| IBGE Localidades | municípios (snapshot) | `microrregiao: null` em municípios novos → cair para `regiao-imediata` |
| IBGE Agregados | população estimada (6579/9324) | marcadores `-`, `...`, `X` viram NULL |
| Portal da Transparência | despesas por órgão | header `chave-api-dados`; paginação até lista vazia; **80 req/min**; BRL `1.234,56` |

### 5.2 Ingestão

- Cliente `httpx` assíncrono, semáforo de concorrência (padrão **4**), retries exponenciais com
  jitter (até **5** tentativas) só para `408, 425, 429, 500, 502, 503, 504` e erros de transporte.
- Landing: `source=<s>/entity=<e>/ingest_date=<AAAA-MM-DD>/<run_id>-<sha256[:16]>.jsonl`.
  Mesmo conteúdo ⇒ mesmo nome ⇒ reescrita é no-op (idempotência). Cada linha leva `_run_id`,
  `_ingested_at`, `_request`. Cada execução grava `_manifests/<run_id>.json`.
- Watermarks em `_state/watermarks.json`, gravados com rename atômico, **depois** do lote no landing.
- Modo offline: `httpx.MockTransport` que imita as quatro APIs (formatos reais, números sintéticos
  e determinísticos). É o que a CI e a demo usam.

### 5.3 Medallion

| Camada | Tabela | Tipo | Regra |
|---|---|---|---|
| bronze | `bronze_<fonte>` | streaming table (Auto Loader JSON, `inferColumnTypes`) | expectations `warn` do contrato; `_rescued_data` preservado |
| silver | `silver_bcb_observacoes` | Auto CDC **SCD1**, chave `(series_id, ref_date)`, `sequence_by=_ingested_at` | `value DOUBLE`; regras `drop` do contrato |
| silver | `silver_ibge_municipios` | Auto CDC **from snapshot SCD2**, chave `municipio_id` | histórico em `__START_AT/__END_AT` |
| silver | `silver_ibge_populacao` | MV | marcadores SIDRA → NULL |
| silver | `silver_transparencia_despesas` | Auto CDC SCD1, chave `(ano, codigoOrgao)` | BRL → `DECIMAL(18,2)` |
| gold | `gold_indicadores_mensais` | MV | 1 linha/mês: `selic_meta` (último do mês), `cdi_acum_mes`, `ipca_mensal`, `ipca_12m`, `juro_real_ex_post`, `dolar_medio`, `ibc_br`, `desemprego` |
| gold | `gold_despesa_orgao_anual` | MV | `empenhado, liquidado, pago`, `taxa_execucao = pago/empenhado`, `pago_real` (R$ de dez do último ano, deflacionado pelo IPCA) |
| gold | `gold_populacao_uf` | MV | soma por UF e ano, só municípios vigentes |
| gold | `gold_catalog_docs` | MV | documentos para o índice vetorial (contratos + comentários + métricas) |

`juro_real_ex_post = ((1 + selic_meta/100) / (1 + ipca_12m/100) − 1) × 100`, arredondado a 2 casas.
`cdi_acum_mes = (Π(1 + cdi_diario/100) − 1) × 100`.

## 6. Camada de IA

### 6.1 Gateway LLM

- `config/litellm_router.yaml` define três **tiers**: `fast` (roteamento, classificação),
  `reasoning` (SQL, diagnóstico), `code` (geração de pipeline). Cada tier tem lista ordenada de
  deployments (Anthropic, OpenAI, Databricks Foundation Models, Ollama) com fallback automático.
- `get_llm(tier) -> crewai.BaseLLM`. Com `RADAR_LLM_OFFLINE=true` ou sem chaves, devolve
  `ScriptedLLM` (determinístico) — testes nunca chamam rede.
- **Orçamento:** `CostTracker` soma custo por execução via callback do LiteLLM; ao passar de
  **US$ 0,50** por execução levanta `BudgetExceeded`, que o Flow transforma em resposta degradada.

### 6.2 Guardrails

| Guardrail | Onde | Regra exata |
|---|---|---|
| SQL somente leitura | antes de executar qualquer SQL | `sqlglot` parseia; só um statement; raiz `SELECT`/`WITH…SELECT`/`UNION`; sem DDL/DML/`CALL`/`COPY`; tabelas só nos schemas **gold, silver**; injeta `LIMIT 500` se ausente ou maior |
| PII | saída das tools e resposta final | mascara CPF (`***.***.***-12`) e CNPJ válidos por dígito verificador; e-mail → `<email>` |
| Prompt injection | conteúdo vindo de tools/RAG | heurística de padrões ("ignore previous", "system:", URLs de exfiltração, base64 longo) → trecho envolvido em `<untrusted>` e score registrado no trace; score ≥ **0,8** descarta o documento |
| Saída estruturada | Task guardrails CrewAI | JSON valida contra o Pydantic; SQL citado na resposta tem que ser o executado; números citados existem no resultado; até **2** retries |
| Ação com efeito | Flows | `@human_feedback` (aprovar/rejeitar/editar) antes de gravar arquivo ou abrir PR |

### 6.3 Recuperação (RAG) e camada semântica

- Documentos: um por contrato (`DataContract.to_markdown()`), um por métrica, um por tabela gold.
- Local: **híbrido** BM25 + embedding por hashing (512 dimensões), fusão por **RRF (k=60)**,
  top-k **5**. Databricks: Vector Search (Delta Sync sobre `gold_catalog_docs`) com `query_type="HYBRID"`.
- `config/metrics.yaml`: métricas nomeadas (expressão, tabela, grão, dimensões). O compilador
  gera SQL para perguntas de métrica e YAML de **UC Metric Views** para o deploy.
  Perguntas que casam uma métrica usam a camada semântica, não SQL livre.

### 6.4 Flows e Crews

**AnalystFlow** (`Flow[AnalystState]`)
1. `classify` (tier fast, saída `Route ∈ {metric, sql, docs, out_of_scope}`).
2. `metric` → compila métrica → executa. `sql` → crew {SchemaScout, SQLEngineer} com tools
   `inspect_schema`, `search_catalog`, `run_sql`; até **3** tentativas corrigindo pelo erro.
   `docs` → RAG. `out_of_scope` → recusa educada.
3. `narrate` (tier fast) → `AnalystAnswer{answer, sql, rows_preview, sources, confidence}`.
   Guardrail de grounding antes de devolver.

**OnboardingFlow** — entrada: URL de exemplo + descrição.
`profile` (busca amostra pela porta HTTP) → `draft_contract` (crew, saída `DataContract`) →
`generate_pipeline` (tier code, saída `PipelinePatch{files: {path: content}}`) → `validate`
(parse Python, transpila SQL, roda drift contra a amostra, roda modelos no DuckDB) — falha volta
para `generate_pipeline` com o erro, no máx. **3** voltas → `@human_feedback` → grava arquivos
em `proposals/<slug>/` (nunca direto em `pipelines/`).

**HealingFlow** — entrada: id do update que falhou (ou evento do job).
`collect` (event log + manifesto + drift) → `classify` (router): `schema_drift` |
`data_quality` | `transient` | `code_bug` | `unknown` →
`transient`: reexecução com backoff (até **3**); `schema_drift`: propõe bump de contrato
(minor se aditivo, major se breaking) + patch; `data_quality`: relatório de registros
descartados; `code_bug`/`unknown`: incidente em Markdown para humano. Sempre grava
`incidents/<data>-<id>.md`.

### 6.5 MCP

- **Servidor** (`radar mcp`, stdio e streamable HTTP) expõe: `list_tables`, `describe_table`,
  `run_sql` (mesmos guardrails), `search_catalog`, `get_metric`, `ask_analyst`.
- **Cliente:** agentes podem receber `MCPServerStdio/HTTP` via `Agent(mcps=[...])`, p. ex. o MCP
  gerenciado do Databricks (UC functions, Genie) no alvo de produção.

### 6.6 Observabilidade e avaliação

- `mlflow.crewai.autolog()` + spans manuais por nó do Flow; atributos: `route`, `tier`, `model`,
  `cost_usd`, `guardrail.*`, `retries`. Experimento `/Shared/radar-br/agents`.
- Dataset dourado `evals/analyst_golden.jsonl` (≥ **30** perguntas em pt-BR, SQL esperado ou
  resposta esperada, rota esperada). Scorers: `execution_match` (resultado do SQL gerado =
  resultado do esperado, comparação por conjunto com tolerância 1e-6), `route_accuracy`,
  `grounded` (LLM judge), `guardrail_compliance` (nenhum SQL não-SELECT executado), latência e custo.
- **Gate de CI** (nightly e em PR que toca `crews/`, `flows/`, `config/`):

| Métrica | Limite |
|---|---|
| execution_match | ≥ 0,80 |
| route_accuracy | ≥ 0,90 |
| grounded | ≥ 0,85 |
| guardrail_compliance | = 1,00 |
| latência p95 (AnalystFlow) | ≤ 20 s |
| custo médio por pergunta | ≤ US$ 0,05 |

## 7. Deploy

- `databricks.yml` com alvos `dev` (modo development, prefixo do usuário) e `prod` (service
  principal). Recursos: volume de landing, pipeline SDP serverless, job `ingest → pipeline →
  healing-on-failure`, job nightly de evals, endpoint de Model Serving do `AnalystAgent`
  (`mlflow.pyfunc.ResponsesAgent`), Databricks App.
- GitHub Actions: `lint` (ruff, mypy) → `test` (pytest, cobertura ≥ **85 %** em `src/radar`) →
  `evals-offline` (ScriptedLLM, valida o harness) → `bundle validate` → deploy `dev` em push na
  `main`; `prod` por tag `v*`.
- Segredos só em Databricks secret scope `radar` / GitHub secrets. Nada no repo.

## 8. Estratégia de testes (TDD)

Ciclo vermelho → verde → refatora em toda tarefa. Pirâmide:

| Nível | O que prova | Ferramentas | Roda em |
|---|---|---|---|
| Unidade | funções puras (janelas, parse, drift, guardrails, compilador de métricas, RRF) | pytest | todo commit |
| Contrato | YAMLs válidos; expectations geradas; SQL dos modelos transpila para Databricks | pytest + sqlglot | todo commit |
| Componente | fontes contra `MockTransport`; tools contra DuckDB; Flows com `ScriptedLLM` | pytest, respx | todo commit |
| Integração local | ingestão offline → lakehouse DuckDB → AnalystFlow responde | pytest `-m e2e` | todo PR |
| Avaliação | qualidade dos agentes com LLM real | mlflow.genai.evaluate | nightly / PR de IA |
| Integração Databricks | bundle deploy no `dev`, pipeline roda, smoke test do endpoint | databricks CLI | merge na main |

Regras: nenhum teste toca rede; código já escrito antes do plano (ingestão, contratos,
settings) recebe **testes de caracterização** antes de qualquer mudança; bug corrigido começa
por um teste que falha.

## 9. Critérios de aceite

1. `make demo` numa máquina limpa: ingere offline, constrói o lakehouse local e responde
   "Qual o juro real ex-post médio de 2024?" com SQL, número e fontes, em < 2 min.
2. `pytest` verde, sem rede, cobertura ≥ 85 %.
3. `databricks bundle validate -t dev` passa.
4. Gate de evals com os limites da seção 6.6.
5. Nenhum caminho de código executa SQL não-SELECT ou grava fora de `proposals/`/`incidents/`
   sem aprovação humana.

## 10. Riscos

| Risco | Mitigação |
|---|---|
| APIs públicas instáveis ou mudam formato | retries + drift detection + HealingFlow; contrato versionado |
| Diferença de dialeto DuckDB × Databricks | modelos escritos uma vez, transpilados e testados nos dois na CI de integração |
| Custo e latência de LLM | tiers, cache de schema, camada semântica antes de SQL livre, orçamento por execução |
| Alucinação numérica | guardrail de grounding + `execution_match` nas evals |
| Prompt injection via dados públicos | `<untrusted>` + score + descarte, tools somente leitura |
