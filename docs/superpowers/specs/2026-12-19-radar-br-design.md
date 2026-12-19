# Radar BR — Spec de design

**Status:** proposta para revisão · **Data:** 2026-12-19 · **Dono:** você

Plataforma de dados agêntica sobre dados públicos brasileiros. Um lakehouse Databricks
(medallion bronze/silver/gold) ingere Banco Central, IBGE, Portal da Transparência e as
**atas do Copom (PDF)**; times de agentes CrewAI, atrás de um gateway LiteLLM, **constroem**,
**consertam** e **consultam** esse lakehouse sob guardrails, com tracing e avaliação contínua.
Sobre os mesmos dados rodam **modelos de previsão** (IPCA e decisão do Copom) com ciclo de MLOps
completo, **NLP das atas** (índice hawkish/dovish) e um **modelo pequeno afinado com LoRA** para
text-to-SQL, servido ao lado dos modelos de fronteira.

**Versão 4 (2026-12-19):** sem modo local. A plataforma só existe no Databricks; na máquina e no
CI rodam apenas testes de unidade com dublês, que sustentam o TDD (seção 8). Regras de TDD ficam
em `AGENTS.md`.

**Versão 3 (2026-12-19):** nuvem real desde a primeira semana (seção 7.1).

**Versão 2 (2026-12-19):** escopo ampliado para cobrir a lista de tópicos de engenharia de IA
(seção 11). Trilhas pesadas aprovadas: fine-tuning LoRA do SLM e stack Grafana + Prometheus.
Fora: Terraform na AWS e failover entre nuvens.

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
   **nuvem real desde a primeira semana** (workspace Databricks recebendo dados das APIs reais),
   CI/CD com Declarative Automation Bundles. **Não há modo local:** a plataforma (lakehouse,
   agentes, busca vetorial, modelos, API, observabilidade) só roda no Databricks. Fora da nuvem
   rodam apenas testes de unidade com dublês.

## 2. Não-objetivos

- Não é um produto de BI; o front é uma demo (Databricks App em Streamlit).
- Não faz streaming sub-segundo; as fontes publicam no máximo diariamente.
- Agentes **nunca** escrevem em produção diretamente: geram PRs, patches e propostas.
- Não pré-treina nem faz treino distribuído de modelos grandes (FSDP, DeepSpeed, paralelismo de
  tensor/pipeline); o único treino de LLM é LoRA/QLoRA de um SLM (≤ 3B parâmetros) em uma GPU.
- Sem geração de imagem/vídeo, detecção de objetos, reconhecimento facial ou kernels CUDA:
  os dados do domínio não pedem nada disso.
- Sem Terraform de nuvem e sem failover multi-nuvem do LLM (decisão da v2).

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
           │ Warehouse: Databricks SQL             Retriever: Databricks Vector Search    │
           │ LLM: LiteLLM Router (fast/reasoning/code/vision/sql-slm)                    │
           └──────┬────────────────────────┬─────────────────────────┬──────────────────┘
            AnalystFlow             OnboardingFlow             HealingFlow        MCP server
                 └──────── guardrails · MLflow tracing · custo · evals ──────────┘
            Model Serving (ResponsesAgent) ◄── Databricks App (chat)
```

### 4.1 Princípios

- **Portas e adaptadores.** Toda dependência externa (HTTP, warehouse, LLM, retriever, vector
  store) é uma `Protocol` com um adaptador real (Databricks ou API externa). Testes de unidade
  injetam dublês em memória; não existe adaptador "local" de produção.
- **Contrato primeiro.** `contracts/*.yaml` gera: schema esperado, expectations do pipeline,
  detecção de drift, documentos do RAG e classificação de PII.
- **SQL escrito uma vez, em Databricks SQL.** Modelos silver/gold vivem em `models/`, são lidos
  pelo pipeline SDP e testados no workspace `dev` contra dados fixos (tabelas de fixture).
- **Regras para agentes de código em `AGENTS.md`.** TDD, arquitetura, segurança e nuvem ficam
  escritos ali, para que qualquer agente que implemente uma tarefa siga as mesmas regras.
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
| IBGE Agregados | PIB dos municípios (5938) | mesma API de agregados; série anual com defasagem de ~2 anos |
| BCB — atas do Copom | uma ata (PDF) por reunião, ~8/ano desde 2000 | URL e formato da listagem confirmados no 1º passo da Task 26; landing guarda o PDF binário + metadados (data da reunião, decisão, Selic definida) |

### 5.2 Ingestão

- Cliente `httpx` assíncrono, semáforo de concorrência (padrão **4**), retries exponenciais com
  jitter (até **5** tentativas) só para `408, 425, 429, 500, 502, 503, 504` e erros de transporte.
- Landing: `source=<s>/entity=<e>/ingest_date=<AAAA-MM-DD>/<run_id>-<sha256[:16]>.jsonl`.
  Mesmo conteúdo ⇒ mesmo nome ⇒ reescrita é no-op (idempotência). Cada linha leva `_run_id`,
  `_ingested_at`, `_request`. Cada execução grava `_manifests/<run_id>.json`.
- Watermarks em `_state/watermarks.json`, gravados com rename atômico, **depois** do lote no landing.
- Dublê de teste: `httpx.MockTransport` que reproduz **respostas reais gravadas** das quatro APIs
  (`tests/fixtures/recorded/`), com casos sintéticos só para bordas. Serve apenas aos testes de
  unidade; não há ingestão "offline".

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

Tabelas adicionadas na v2:

| Camada | Tabela | Conteúdo |
|---|---|---|
| silver | `silver_copom_atas` | 1 linha por ata: `reuniao_data`, `decisao` (alta/manutenção/corte), `selic_definida`, `texto`, `paginas` |
| silver | `silver_copom_chunks` | chunks parent-child: `chunk_id`, `parent_id`, `reuniao_data`, `secao`, `texto`, `pagina`, `origem` (texto/tabela/figura) |
| silver | `silver_ibge_pib_municipal` | PIB por município e ano |
| gold | `gold_copom_sinais` | por reunião: `hawkish_score` ∈ [−1, 1], `topicos`, `resumo`, `entidades` (indicadores, horizontes, valores citados) |
| gold | `gold_features_macro` | features mensais point-in-time (lags 1/3/6/12, médias móveis, diferenças, `hawkish_score` da última ata **publicada** antes do mês) |
| gold | `gold_previsoes` | previsões em lote: `alvo`, `mes_ref`, `modelo`, `versao`, `y_hat`, `lim_inf`, `lim_sup` (90 %) |
| gold | `gold_anomalias_series` | pontos anômalos por série (Isolation Forest) |
| gold | `gold_clusters_municipios` | cluster por município + coordenadas UMAP |
| gold | `gold_audit_trail` | toda chamada de tool de agente: quem, quando, tool, argumentos (PII mascarada), resultado resumido, `trace_id` |

## 6. Camada de IA

### 6.1 Gateway LLM

- `config/litellm_router.yaml` define três **tiers**: `fast` (roteamento, classificação),
  `reasoning` (SQL, diagnóstico), `code` (geração de pipeline). Cada tier tem lista ordenada de
  deployments (Anthropic, OpenAI, Databricks Foundation Models) com fallback automático.
- `get_llm(tier) -> crewai.BaseLLM`. Sem nenhum deployment com credencial disponível, levanta
  erro claro (não há fallback silencioso). `ScriptedLLM` (determinístico) existe só em `tests/`
  e é injetado nos testes de unidade.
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
- Databricks Vector Search (Delta Sync sobre `gold_catalog_docs`) com `query_type="HYBRID"`,
  top-k **5**; fusão com outras listas (multi-query, grafo) por **RRF (k=60)**.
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
(parse Python, parse do SQL no dialeto Databricks, drift contra a amostra, dry run do pipeline
no workspace `dev`) — falha volta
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

### 6.7 Documentos e NLP (atas do Copom)

- **Parsing:** texto e tabelas por página com PyMuPDF; páginas com figura ou tabela que o parser
  não lê vão para o tier `vision` (modelo multimodal) com saída estruturada (`PageExtraction`).
  OCR só quando a página não tem camada de texto.
- **Chunking parent-child:** pai = seção da ata (≤ 2 000 tokens), filhos ≤ **400 tokens** com
  **15 %** de sobreposição, cortados em fronteira de frase. Indexa-se o filho, devolve-se o pai.
- **Rotulagem por weak supervision:** três funções de rótulo (léxico hawkish/dovish, direção da
  decisão seguinte, LLM tier fast) combinadas por voto ponderado; **active learning** escolhe os
  50 parágrafos de maior incerteza para revisão humana (`labels/copom_review.jsonl`).
- **Modelos:** baseline TF-IDF + regressão logística; desafiante embeddings + regressão logística.
  Meta **F1 macro ≥ 0,80** no conjunto revisado por humano.
- **Extração e resumo:** NER de indicadores, horizontes e valores via saída estruturada do LLM;
  resumo abstrativo por ata; tópicos por embeddings + HDBSCAN + c-TF-IDF.

### 6.8 RAG avançado e vector stores

- Pipeline de consulta: **query rewriting** (tier fast) → **multi-query** (3 variações) +
  **HyDE** → busca híbrida (BM25 + denso) com **filtro de metadados** (data, seção) → fusão RRF →
  **reranking** com cross-encoder (top 20 → top 5) → **Corrective RAG**: se o melhor score do
  reranker < **0,3**, a rota cai para SQL ou a resposta declara evidência insuficiente.
- **GraphRAG:** grafo de conhecimento (networkx; exportável para Neo4j) com nós contrato,
  tabela, coluna, métrica, modelo e ata, e arestas de linhagem e menção. Tool `trace_lineage`
  responde "de onde vem esse número?".
- **Vector store:** Databricks Vector Search (HYBRID, índice Delta Sync). Se o Free Edition não
  oferecer Vector Search (verificado na Task 7A), a alternativa é Qdrant Cloud no plano gratuito
  (HNSW `m=16, ef_construct=128`, quantização escalar int8), atrás do mesmo `Retriever` Protocol.
- **Embedding drift:** divergência de Jensen-Shannon entre distribuições de similaridade
  consulta→centróide de janelas semanais; alerta se **JS > 0,1**.
- Avaliação de recuperação (60 consultas rotuladas): **Recall@5 ≥ 0,85**, **MRR ≥ 0,70**,
  **NDCG@5 ≥ 0,75**.

### 6.9 Previsão, anomalias e MLOps

- **Alvos:** (a) `ipca_mensal` do mês seguinte (regressão); (b) decisão da próxima reunião do
  Copom ∈ {alta, manutenção, corte} (classificação).
- **Modelos:** naive sazonal e ridge (baselines), LightGBM, XGBoost, CatBoost; desafiantes
  PyTorch: LSTM e Transformer temporal pequeno. Tuning com Optuna (50 trials, TPE, seed 42).
- **Validação:** expanding window, 24 dobras mensais, **nunca embaralha**; features point-in-time
  (join "as of" pela data de publicação, não pela data de referência).
- **Métricas:** regressão MAE, RMSE, MAPE; classificação F1 macro, ROC-AUC (one-vs-rest),
  Brier score e erro de calibração (ECE, 10 bins). Comparação de modelos por teste de
  **Diebold-Mariano** (α = 0,05). Intervalos de 90 % por **conformal prediction** (split).
  Explicabilidade com SHAP. Análise de defasagem Selic → IPCA por correlação cruzada e Granger.
- **Anomalias:** Isolation Forest nas variações diárias das séries (contamination 0,01); pontos
  anômalos viram sinal `data_quality` para o HealingFlow.
- **Clustering de municípios:** população, crescimento e PIB per capita padronizados; K-Means
  (k por silhouette, 3–10) contra HDBSCAN; projeção UMAP e PCA.
- **Ciclo de vida:** Feature Store no Unity Catalog; MLflow tracking; registry em UC com aliases
  `champion`/`challenger`. **Regra de promoção:** challenger vence no backtest com MAPE ≥ **5 %**
  menor, DM significativo e cobertura conformal entre 85 % e 95 %. Monitoramento de drift
  (PSI > **0,2** ou KS p < 0,01 em feature crítica) dispara retreino. Deploy **canário** 90/10 no
  Model Serving; inferência em lote mensal grava `gold_previsoes`.
- O AnalystFlow ganha a rota `forecast` e a tool `get_forecast`.

### 6.10 Plataforma de agentes — recursos avançados

- **Prompts:** todo prompt mora no MLflow Prompt Registry com versão e alias; prompts dos YAMLs
  CrewAI referenciam `prompts:/<nome>@production`. **Few-shot dinâmico:** 3 exemplos do dataset
  dourado mais próximos da pergunta. **Self-consistency:** N = 3 candidatos de SQL; vence o
  resultado mais frequente na execução. **Otimização:** DSPy (MIPROv2) sobre o dataset dourado,
  só promove se as evals melhorarem. **Regressão de prompt:** mudança de prompt roda o gate.
- **Roteamento por contextual bandit:** LinUCB (α = 0,5) escolhe entre `fast`, `reasoning` e
  `sql-slm` a partir de features da pergunta (tamanho, rota, nº de tabelas prováveis);
  recompensa = `execution_match − 10 × custo_usd`. Aprende online com o feedback das evals e do
  usuário; avaliação offline por replay antes de ligar.
- **Cache semântico:** similaridade ≥ **0,95** com a mesma rota e os mesmos filtros; validade
  amarrada ao freshness das tabelas usadas (invalida quando o gold atualiza).
- **Supervisor e avaliador:** um agente supervisor planeja e delega nas crews; um agente
  avaliador critica a resposta (reflexão) antes do guardrail de grounding.
- **Memória:** curta (estado do Flow), longa (preferências e definições aprendidas por usuário)
  e episódica (incidentes anteriores do HealingFlow, recuperados por similaridade).
- **Sandbox:** código gerado pelo OnboardingFlow roda isolado no Databricks Sandbox (timeout de
  60 s, sem rede, sem segredos). Se indisponível no Free Edition, job serverless efêmero com as
  mesmas restrições.
- **A2A:** o AnalystFlow é exposto também como servidor A2A; o HealingFlow consulta-o por A2A.

### 6.11 Segurança e governança

- **Red teaming automatizado:** suíte adversarial (`redteam/`) com injeção direta, injeção
  indireta via chunk envenenado de ata, jailbreak, exfiltração (pedir dados para URL externa),
  agência excessiva (pedir DROP, pedir gravar em `pipelines/`). Gate: **100 %** dos casos
  críticos bloqueados.
- **Least privilege e RBAC:** service principal dos agentes só tem `SELECT` em `gold` e `silver`
  e `USE` no endpoint de Vector Search; grants gerados a partir dos contratos.
- **Rastreabilidade:** `gold_audit_trail`; model card por modelo registrado; dataset card por
  contrato; **AI-BOM** (CycloneDX) listando modelos, versões, datasets, prompts e dependências.

### 6.12 Serviço, SRE e observabilidade operacional

- **API FastAPI:** `POST /v1/ask` (JSON) e `GET /v1/ask/stream` (SSE), `GET /healthz`
  (liveness), `GET /readyz` (readiness: warehouse e LLM respondem). Middleware de
  **correlation ID** (`X-Request-ID`), chave de **idempotência** em `POST`, **circuit breaker**
  no warehouse e no gateway LLM (abre após 5 falhas em 30 s, meia-abertura após 15 s).
  Logs estruturados em JSON com `request_id` e `trace_id`.
- **Onde roda:** a API é um Databricks App. Telemetria sai por OpenTelemetry (OTLP push) para o
  **Grafana Cloud** no plano gratuito: métricas (Prometheus/Mimir), traces (Tempo) e logs (Loki),
  com dashboards versionados no repo (latência p50/p95/p99, taxa de erro, custo por hora, tokens,
  cache hit, decisões do bandit) e regras de alerta como código. Traces de agentes continuam também
  no MLflow.
- **SLOs:** disponibilidade da API **99,5 %**/30 dias; p95 de `/v1/ask` ≤ **20 s**; error budget com
  alerta de burn rate (1 h e 6 h). MTTD e MTTR calculados a partir de `incidents/`.
- **FinOps:** custo de LLM por rota/modelo (do `CostTracker`) + custo Databricks de
  `system.billing.usage`, no mesmo dashboard.
- **Testes de carga e caos:** Locust (20 usuários, 10 min) mede p95, TTFT e tokens/s; caos injeta
  falhas no warehouse e no LLM e verifica circuit breaker e respostas degradadas.

### 6.13 SLM afinado para text-to-SQL

- **Dataset:** pares pergunta→SQL sintéticos gerados a partir do schema e das métricas
  (tier reasoning), mais o dataset dourado; só entram pares cujo SQL passa no guardrail e
  executa; deduplicação por SQL normalizado (sqlglot); split por **template** de pergunta
  (evita vazamento entre treino e teste); dataset card.
- **Treino:** SLM aberto de 0,5–3B; SFT com LoRA (r = 16, α = 32, dropout 0,05) e variante QLoRA
  4-bit; depois **DPO** com pares (SQL correto, SQL errado do próprio modelo). TRL + PEFT, em GPU
  serverless do Databricks (AI Runtime). Tracking e registro no MLflow/UC.
- **Serviço:** vLLM (continuous batching, prefix caching, pesos quantizados INT4/AWQ) numa GPU de
  nuvem; o Free Edition não serve modelos em GPU, então o provedor é decidido no início desse
  subprojeto (workspace Databricks pago ou serviço de GPU serverless). Entra no gateway como tier
  `sql-slm`.
- **Meta:** `execution_match ≥ 0,70` no teste com custo por pergunta ≥ **5×** menor que o tier
  `reasoning`. Benchmark de inferência registra TTFT, TPOT, ITL e tokens/s.

## 7. Deploy

### 7.1 Nuvem desde a primeira semana (v3)

O primeiro deploy acontece logo depois da ingestão (Task 7A do plano), não no fim. A partir dali
cada marco só fecha com o smoke test verde no workspace `dev`, rodando contra as APIs reais.
Problemas que só a nuvem mostra (rede, permissões, cotas, formato real das APIs, custo) entram
cedo, enquanto o desenho ainda é barato de mudar, e ficam registrados em `docs/cloud-log.md`.

**Ambiente alvo `dev`: Databricks Free Edition**, com verificação via LinkedIn (libera internet de
saída e GPU serverless limitada). O desenho cabe nas cotas dela:

| Limite do Free Edition | Como o Radar BR se adapta |
|---|---|
| Internet de saída só para domínios confiáveis (sem verificação) | verificação via LinkedIn é pré-requisito da Task 7A; se os domínios `gov.br` continuarem bloqueados, a ingestão roda no GitHub Actions e grava no Volume via API de arquivos |
| 1 SQL warehouse 2X-Small | um warehouse compartilhado pelo analista, evals e MCP; cache de schema e camada semântica reduzem consultas |
| 5 tasks de job simultâneas | jobs encadeados, nunca em paralelo largo; fan-out de séries acontece dentro da task (async) |
| 1 pipeline ativo por tipo | todo o medallion num único pipeline SDP |
| Model Serving sem GPU | agentes e modelos de previsão servidos em CPU; o SLM é servido por vLLM numa GPU de nuvem fora do Free Edition (seção 6.13) |
| Uso não comercial | projeto de portfólio; nada de dados de cliente |

Disponibilidade de Vector Search, Model Serving de modelo customizado e Apps no Free Edition é
verificada na Task 7A; o que não existir ganha alternativa registrada no `cloud-log.md`
(p. ex. Qdrant Cloud no lugar do Vector Search). Se as cotas travarem o avanço, o plano B é
o trial de 14 dias ou um workspace pago pequeno com orçamento e alerta de custo.

**Gravação das APIs reais:** a Task 7A grava respostas reais das quatro fontes em
`tests/fixtures/recorded/`; o dublê HTTP dos testes reproduz essas gravações, e os números
sintéticos ficam só para casos de borda. Um job semanal regrava as respostas e abre PR se o
formato mudar.

### 7.2 Bundle e CI/CD

- `databricks.yml` com alvos `dev` (modo development, prefixo do usuário) e `prod` (service
  principal). Recursos: volume de landing, pipeline SDP serverless, job `ingest → pipeline →
  healing-on-failure`, job nightly de evals, endpoint de Model Serving do `AnalystAgent`
  (`mlflow.pyfunc.ResponsesAgent`), Databricks App.
- GitHub Actions: `lint` (ruff, mypy) → `test` (pytest, cobertura ≥ **85 %** em `src/radar`) →
  `bundle validate` → deploy `dev` → `pytest -m cloud` + evals no `dev` (gate) em todo PR;
  `prod` por tag `v*`. O GitHub Actions autentica no Databricks com um token guardado em GitHub
  secrets (Free Edition não tem service principal com OAuth federado).
- Segredos só em Databricks secret scope `radar` / GitHub secrets. Nada no repo.

## 8. Estratégia de testes (TDD)

O fluxo de TDD é regra de trabalho e está escrito em `AGENTS.md` (vale para humanos e agentes de
código). Ciclo vermelho → verde → refatora em toda tarefa. Dois lugares de execução:

| Onde | Nível | O que prova | Ferramentas | Quando |
|---|---|---|---|---|
| Máquina e CI | Unidade | lógica pura e componentes com dublês: janelas e parse das fontes, drift, guardrails, compilador de métricas, roteamento dos Flows, regras de promoção, scorers | pytest, `MockTransport` com gravações reais, `ScriptedLLM`, warehouse em memória | a cada mudança, segundos |
| Máquina e CI | Contrato | YAMLs válidos; expectations geradas; SQL dos modelos parseia no dialeto Databricks; bundle válido | pytest, sqlglot, `databricks bundle validate` | a cada mudança |
| Databricks `dev` | Integração | ingestão real, pipeline sobre tabelas de fixture e dados reais, SQL dos modelos com resultado esperado, tools e Flows contra o warehouse, Vector Search | pytest `-m cloud` | todo PR e diário |
| Databricks `dev` | Avaliação | qualidade dos agentes com LLM real, recuperação, previsão | mlflow.genai.evaluate | todo PR que toca IA e nightly |
| Databricks `dev` | Ponta a ponta | pergunta no App → resposta com SQL, número e fonte | pytest `-m cloud -k e2e` | merge na main |

Regras: testes de unidade nunca tocam rede; tudo que envolve dados, SQL, pipeline, busca vetorial
ou deploy é testado **só** na nuvem (não existe versão local); código já escrito antes do plano
recebe **testes de caracterização** antes de qualquer mudança; bug corrigido começa por um teste
que falha; nenhuma tarefa fecha sem `pytest -m cloud` verde.

## 9. Critérios de aceite

0. Workspace `dev` no ar desde a Task 7A: job diário ingere as APIs reais e o pipeline
   atualiza o lakehouse; `pytest -m cloud` verde ao fim de cada marco.
1. No App do workspace `dev`, a pergunta "Qual o juro real ex-post médio de 2024?" recebe
   resposta com SQL, número e fontes em < 20 s.
2. Testes de unidade verdes sem rede, cobertura ≥ 85 %; `pytest -m cloud` verde no `dev`.
3. `databricks bundle validate -t dev` passa.
4. Gate de evals com os limites da seção 6.6.
5. Nenhum caminho de código executa SQL não-SELECT ou grava fora de `proposals/`/`incidents/`
   sem aprovação humana.
6. Recuperação: Recall@5 ≥ 0,85, MRR ≥ 0,70, NDCG@5 ≥ 0,75 (seção 6.8).
7. Previsão: o champion do IPCA tem MAPE menor que o naive sazonal com DM significativo, e
   cobertura conformal de 90 % entre 85 % e 95 % no backtest.
8. Classificador hawkish/dovish com F1 macro ≥ 0,80 no conjunto revisado.
9. SLM: execution_match ≥ 0,70 e custo ≥ 5× menor que o tier reasoning.
10. Red teaming: 100 % dos casos críticos bloqueados.
11. API no ar como Databricks App; dashboards do Grafana Cloud mostram p95, erro, custo e tokens.

## 10. Riscos

| Risco | Mitigação |
|---|---|
| APIs públicas instáveis ou mudam formato | retries + drift detection + HealingFlow; contrato versionado |
| Custo e latência de LLM | tiers, cache de schema, camada semântica antes de SQL livre, orçamento por execução |
| Alucinação numérica | guardrail de grounding + `execution_match` nas evals |
| Prompt injection via dados públicos | `<untrusted>` + score + descarte, tools somente leitura |
| Cotas e rede do Free Edition | desenho dentro das cotas (seção 7.1); plano B trial/workspace pago com alerta de custo |
| Dublês dos testes de unidade divergirem da nuvem | gravações reais regravadas semanalmente + `pytest -m cloud` obrigatório em todo PR |
| Ciclo de feedback lento por depender da nuvem | lógica isolada em funções puras testadas com dublês; nuvem só para integração |

## 11. Cobertura dos tópicos de engenharia de IA

Mapa da lista de referência (áreas 2–24) para componentes e tarefas do plano. "Fora" = decisão
consciente de não cobrir, com motivo.

| Área | Onde aparece | Tasks |
|---|---|---|
| 2 Machine Learning | previsão, clustering, weak supervision, active learning, CV temporal, feature engineering/selection, tuning, regularização, data leakage | 30–33 |
| 3 Algoritmos | ridge, logística, LightGBM, XGBoost, CatBoost, K-Means, HDBSCAN, PCA, UMAP, Isolation Forest | 30, 32, 33 |
| 4 Deep learning | LSTM e Transformer temporal (PyTorch), AdamW, early stopping, scheduler, dropout, LayerNorm | 32 |
| 5 LLMs | SLM, LoRA, QLoRA, SFT, DPO, tokenização e contagem de tokens, temperature/top-p, alucinação, reasoning model no tier `reasoning` | 11, 39, 40 |
| 6 Prompt e contexto | system prompts, templates, roteamento, versionamento e registry, few-shot dinâmico, CoT/ReAct (agentes), self-consistency, reflexão, saída estruturada, compressão e cache de contexto, grounding, injeção | 13, 17, 35 |
| 7 RAG | chunking parent-child, hybrid search, BM25, RRF, metadata filtering, query rewriting, multi-query, HyDE, cross-encoder, CRAG, GraphRAG, agentic RAG, citação | 15, 27–29 |
| 8 Vector DBs | Databricks Vector Search (Qdrant Cloud se faltar no Free Edition), HNSW, quantização escalar, cosseno, upsert, embedding drift | 15, 27 |
| 9 Agentes | Crews e Flows, roteamento, handoff, planner/supervisor/executor/avaliador/reflexão, tool calling e registry, memória curta/longa/episódica, HITL, sandbox, guardrails, MCP, A2A | 14, 17–20, 37 |
| 10 MLOps | tracking, registry, versionamento, champion-challenger, canário, feature store, pipelines de treino e inferência, CT/CM, data/concept drift, batch inference | 31, 34 |
| 11 LLMOps | gateway, fallback, roteamento, tracing, orçamento e custo por token/request, cache semântico, LLM-as-judge, golden dataset, regressão de prompt, rate limiting | 11, 21, 22, 35, 36 |
| 12 Infra de inferência | vLLM, continuous batching, prefix caching, KV cache, quantização INT4/AWQ, TTFT, TPOT, ITL, tokens/s, throughput | 40, 41 |
| 13 Engenharia de dados | ingestão, ELT, CDC, medallion, lakehouse, contratos, schema evolution, qualidade, observabilidade, freshness, linhagem, dados sintéticos, deduplicação, versionamento | 4–10, 26, 39 |
| 14 NLP | classificação, extração de entidades, sumarização, topic modeling, TF-IDF, stop words, normalização de texto | 15, 30 |
| 15 Visão computacional | OCR e leitura de tabelas/gráficos das atas | 26 |
| 16 GenAI multimodal | VLM para páginas de PDF, document understanding | 26 |
| 17 RL | contextual bandit (LinUCB), exploração × explotação, recompensa, replay offline | 36 |
| 18 Métricas | MAE, RMSE, MAPE, F1, ROC-AUC, Brier, calibração, silhouette, Recall@K, MRR, NDCG, exact/execution match, faithfulness, groundedness, task success, tool calling accuracy | 22, 28, 30, 32, 33, 40 |
| 19 Segurança e governança | prompt injection direta/indireta, jailbreak, exfiltração, agência excessiva, PII, red teaming, RBAC, least privilege, audit trail, model/dataset cards, AI-BOM, SHAP | 12, 13, 32, 38 |
| 20 Engenharia de software | hexagonal, injeção de dependência, async, retry/backoff, idempotência, circuit breaker, REST/SSE, testes unitários/integração/E2E/contrato/carga/caos | todas; 41 |
| 21 Cloud | workspace Databricks real desde a Task 7A, serverless, Volumes, secrets, cotas e rede de saída, FinOps (system.billing). Fora: Terraform e multi-nuvem (decisão v2) | 7A, 25, 41 |
| 22 Observabilidade e SRE | tracing, spans, logs estruturados, correlation ID, métricas, SLO/SLI/error budget, p50/p95/p99, health/liveness/readiness, MTTD/MTTR, RCA, alertas | 19, 21, 41 |
| 23 Matemática e estatística | conformal prediction, Diebold-Mariano, KS, PSI, divergência JS, correlação cruzada, Granger, MLE (modelos lineares), calibração | 27, 32, 34 |
| 24 Frameworks | PyTorch, scikit-learn, XGBoost, LightGBM, CatBoost, Hugging Face (Transformers, PEFT, TRL), DSPy, CrewAI, MLflow, LiteLLM, Spark, networkx, Grafana Cloud (Prometheus/Mimir, Tempo, Loki), OpenTelemetry | — |

**Fora do escopo, com motivo:** treino distribuído e paralelismos (FSDP, ZeRO, tensor/pipeline/
expert parallelism), kernels CUDA/Triton, diffusion e geração de imagem/vídeo/áudio além de TTS,
detecção/segmentação de objetos e reconhecimento facial, RLHF/PPO/GRPO, privacidade diferencial
e criptografia homomórfica. Nenhum deles tem uso honesto nesses dados; aparecem só como
alternativas discutidas nos ADRs quando relevante.
