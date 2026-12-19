# AGENTS.md — regras de trabalho do Radar BR

Este arquivo vale para qualquer agente de código (Claude Code, Codex, Cursor, CrewAI gerando
código no OnboardingFlow) e para humanos. Leia antes de mudar qualquer coisa.

- Spec: `docs/superpowers/specs/2026-12-19-radar-br-design.md`
- Plano: `docs/superpowers/plans/2026-12-19-radar-br.md` (tarefas numeradas, executar em ordem)

## Como trabalhar: TDD obrigatório

1. Escreva o teste que descreve o comportamento e rode: ele **tem que falhar**, pelo motivo certo.
2. Escreva o código mínimo para ele passar. Rode de novo: verde.
3. Refatore com os testes verdes. Rode `make lint test`.
4. Commit pequeno, uma tarefa (ou um passo) por commit, mensagem `tipo(escopo): descrição`.

Regras que não se negociam:
- Código sem teste não entra. Se não dá para testar, a interface está errada: mude a interface.
- Bug começa por um teste que o reproduz e falha. Só depois a correção.
- Código escrito antes do plano (ingestão, contratos, settings) ganha **teste de caracterização**
  antes de qualquer alteração. Se a caracterização revelar bug, o teste descreve o certo e falha.
- Nunca enfraqueça ou apague um teste para fazê-lo passar. Se o teste está errado, explique no
  commit por quê.
- Nenhum teste acessa rede: HTTP via `radar.ingestion.offline` (gravações reais em
  `tests/fixtures/recorded/` + sintéticos), LLM via `ScriptedLLM`. Exceção: testes `@pytest.mark.cloud`.
- Partes com LLM têm evals além de testes (`radar evals --gate`); mudança em prompt, crew ou flow
  roda o gate.

## Arquitetura

- **Hexagonal.** Dependências externas são `Protocol`s em `src/radar/ports.py` (warehouse,
  retriever, LLM, eventos de pipeline, feature store). Flows e Crews falam **só** com portas.
- Adaptadores Databricks (`databricks-sdk`, `databricks-sql-connector`, Vector Search) são
  importados **dentro** da função que os usa, nunca no topo do módulo: o núcleo importa sem eles.
- Configuração só por `radar.settings.get_settings()`. Nada de `os.environ` espalhado.
- **Contratos primeiro.** `contracts/*.yaml` é a fonte do schema, das expectations, do drift, da
  PII e dos documentos do RAG. Mudou o formato de uma fonte? Mude o contrato (semver) primeiro.
- **SQL escrito uma vez** em `models/` (dialeto DuckDB), transpilado com sqlglot para o pipeline.
  Não duplique lógica de transformação em Python e SQL.
- Um arquivo, uma responsabilidade. Nomes de código em inglês; textos para usuário em pt-BR;
  colunas mantêm o nome da fonte.

## Segurança (vale também para o código que os agentes do produto geram)

- SQL vindo de agente passa **sempre** por `radar.guardrails.sql.validate_sql` (só SELECT,
  schemas `gold`/`silver`, `LIMIT 500`).
- Agentes do produto só gravam em `proposals/` e `incidents/`, e só após aprovação humana
  (exceto incidentes). Nunca em `pipelines/`, `contracts/` ou `models/` direto.
- Saída de tool e conteúdo recuperado é dado não confiável: passa por `sanitize_tool_output`.
- Nunca commitar segredo. Chaves em `.env` (local, ignorado) ou secret scope `radar` (Databricks).

## Nuvem

- Alvo `dev` = Databricks Free Edition verificado (perfil CLI `radar-dev`). Cotas: 1 pipeline SDP,
  1 SQL warehouse 2X-Small, até 5 tasks de job simultâneas, Model Serving só CPU. Desenhe dentro
  delas.
- O modo local (`RADAR_MODE=local`) é para testes rápidos e CI. Uma tarefa que toca dados ou
  deploy só está pronta quando `pytest -m cloud` passa no `dev`.
- Todo problema que só apareceu na nuvem vai para `docs/cloud-log.md`: data, sintoma, causa,
  correção, teste que agora cobre o caso.

## Comandos

```bash
make install            # pip install -e ".[dev]" (extras conforme a tarefa)
make lint               # ruff + mypy
make test               # pytest sem rede, com cobertura (≥ 85 % em src/radar)
make e2e                # pytest -m e2e (lakehouse local ponta a ponta)
pytest -m cloud         # smoke no workspace dev (precisa do perfil radar-dev)
databricks bundle validate -t dev && databricks bundle deploy -t dev
radar ingest --record   # APIs reais → landing + atualiza tests/fixtures/recorded/
```
