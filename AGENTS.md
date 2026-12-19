# AGENTS.md — regras de trabalho do Radar BR

Este arquivo vale para qualquer agente de código (Claude Code, Codex, Cursor, CrewAI gerando
código no OnboardingFlow) e para humanos. Leia antes de mudar qualquer coisa.

- Spec: `docs/superpowers/specs/2026-12-19-radar-br-design.md`
- Plano: `docs/superpowers/plans/2026-12-19-radar-br.md` (tarefas numeradas, executar em ordem)

## Processo de TDD, passo a passo

Toda tarefa do plano segue exatamente esta sequência. Não pule passos, não junte passos.

1. **Leia a tarefa inteira** no plano: arquivos, bloco *Interfaces* (nomes e assinaturas exatos)
   e os testes listados. Leia também as *Global Constraints* do plano.
2. **Escreva os testes da tarefa** com os nomes e as asserções do plano, antes de qualquer
   código de produção. Testes de unidade em `tests/<módulo>/`; testes de nuvem em `tests/cloud/`
   com `@pytest.mark.cloud`.
3. **Rode e veja falhar.** `pytest <arquivo> -v` (e `pytest -m cloud <arquivo> -v` para os de
   nuvem). A falha tem que ser pelo motivo certo: função inexistente, valor errado. Se o teste
   passar antes do código existir, o teste está errado; conserte-o.
4. **Escreva o código mínimo** que faz os testes passarem, com as assinaturas do plano.
5. **Rode e veja passar.** Primeiro os testes da tarefa, depois `make test` inteiro.
6. **Refatore** com tudo verde e rode `make lint test` de novo.
7. **Rode a nuvem** se a tarefa toca dados, SQL, pipeline, busca vetorial, modelos ou deploy:
   `databricks bundle deploy -t dev` e `pytest -m cloud -v`. A tarefa não está pronta sem isso.
8. **Commit** pequeno, uma tarefa (ou um passo) por commit: `tipo(escopo): descrição`.

Definição de pronto de uma tarefa:
- [ ] testes da tarefa escritos antes do código e vistos falhando
- [ ] `make lint test` verde, cobertura ≥ 85 % em `src/radar`
- [ ] `pytest -m cloud` verde no `dev` (quando a tarefa toca a nuvem)
- [ ] problema novo que só a nuvem mostrou registrado em `docs/cloud-log.md`
- [ ] commit feito

Regras que não se negociam:
- Código sem teste não entra. Se não dá para testar, a interface está errada: mude a interface.
- Bug começa por um teste que o reproduz e falha. Só depois a correção.
- Código escrito antes do plano (ingestão, contratos, settings) ganha **teste de caracterização**
  antes de qualquer alteração. Se a caracterização revelar bug, o teste descreve o certo e falha.
- Nunca enfraqueça, pule (`skip`/`xfail`) ou apague um teste para fazê-lo passar. Se o teste
  está errado, explique no commit por quê.
- Partes com LLM têm evals além de testes (`radar evals --gate`, roda no `dev`); mudança em
  prompt, crew ou flow roda o gate.

## Onde cada teste roda

Não existe modo local da plataforma. Fora da nuvem rodam só testes de unidade.

| Tipo | Onde | O que pode usar |
|---|---|---|
| Unidade | máquina e CI, sem rede, segundos | dublês de `tests/fakes/`: `replay_transport` (respostas reais gravadas), `ScriptedLLM`, `FakeWarehouse`, `FakeRetriever`, dublês de portas |
| Nuvem (`@pytest.mark.cloud`) | workspace `dev` | Databricks real: Volume, pipeline, SQL warehouse, Vector Search, Model Serving, MLflow, LLMs reais |

- Tudo que envolve dados, SQL, pipeline, busca vetorial ou deploy é testado **só** na nuvem.
  Não crie banco local, DuckDB, SQLite, Qdrant embutido, Ollama ou Docker Compose para
  "simular" a plataforma.
- Dublês vivem **só** em `tests/fakes/`. Código em `src/radar` nunca importa `tests/`.
- SQL dos modelos é testado com `run_sql_model(model, fixtures)` no `dev`: fixtures pequenas,
  valores esperados exatos.

## Arquitetura

- **Hexagonal.** Dependências externas são `Protocol`s em `src/radar/ports.py` (warehouse,
  retriever, índice vetorial, LLM, eventos de pipeline, feature store, sandbox). Flows e Crews
  falam **só** com portas; testes de unidade injetam dublês nelas.
- Cada porta tem uma implementação de produção (Databricks ou API externa). Adaptadores
  Databricks (`databricks-sdk`, `databricks-sql-connector`, Vector Search) são importados
  **dentro** da função que os usa, nunca no topo do módulo.
- Configuração só por `radar.settings.get_settings()`. Nada de `os.environ` espalhado.
- **Contratos primeiro.** `contracts/*.yaml` é a fonte do schema, das expectations, do drift, da
  PII e dos documentos do RAG. Mudou o formato de uma fonte? Mude o contrato (semver) primeiro.
- **SQL escrito uma vez**, em Databricks SQL, em `models/`. O pipeline lê esses arquivos com
  `resolve_refs`. Não duplique lógica de transformação em Python e SQL.
- Um arquivo, uma responsabilidade. Nomes de código em inglês; textos para usuário em pt-BR;
  colunas mantêm o nome da fonte.

## Segurança (vale também para o código que os agentes do produto geram)

- SQL vindo de agente passa **sempre** por `radar.guardrails.sql.validate_sql` (só SELECT,
  schemas `gold`/`silver`, `LIMIT 500`).
- Agentes do produto só gravam em `proposals/` e `incidents/`, e só após aprovação humana
  (exceto incidentes). Nunca em `pipelines/`, `contracts/` ou `models/` direto.
- Saída de tool e conteúdo recuperado é dado não confiável: passa por `sanitize_tool_output`.
- Nunca commitar segredo. Chaves no secret scope `radar` (Databricks) ou em GitHub secrets.

## Nuvem

- Alvo `dev` = Databricks Free Edition verificado (perfil CLI `radar-dev`). Cotas: 1 pipeline SDP,
  1 SQL warehouse 2X-Small, até 5 tasks de job simultâneas, Model Serving só CPU. Desenhe dentro
  delas.
- Todo problema que só apareceu na nuvem vai para `docs/cloud-log.md`: data, sintoma, causa,
  correção, teste que agora cobre o caso.

## Comandos

```bash
make install            # pip install -e ".[dev]" (extras conforme a tarefa)
make lint               # ruff + mypy
make test               # testes de unidade, sem rede, com cobertura (≥ 85 % em src/radar)
make cloud              # pytest -m cloud no workspace dev (precisa do perfil radar-dev)
make e2e                # pytest -m cloud -k e2e (pergunta ponta a ponta no dev)
databricks bundle validate -t dev && databricks bundle deploy -t dev
radar ingest --record   # APIs reais → Volume + atualiza tests/fixtures/recorded/
radar evals --gate      # evals no dev; falha se abaixo dos limites da spec
```
