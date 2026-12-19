# Radar BR

Plataforma de dados agêntica sobre dados públicos brasileiros (Banco Central, IBGE, Portal da
Transparência e atas do Copom), construída no Databricks e operada por agentes CrewAI.

> **Status:** em desenvolvimento. A spec e o plano estão prontos; a implementação segue o plano,
> tarefa por tarefa, com TDD.

## Documentos

| Documento | Para quê |
|---|---|
| [Spec de design](docs/superpowers/specs/2026-12-19-radar-br-design.md) | o que o sistema faz, metas numéricas, decisões e o que ficou de fora |
| [Plano de implementação](docs/superpowers/plans/2026-12-19-radar-br.md) | 42 tarefas TDD em 8 marcos, com arquivos, interfaces e testes de cada uma |
| [AGENTS.md](AGENTS.md) | regras de trabalho para humanos e agentes de código: processo de TDD, arquitetura, segurança, nuvem |

## Como começar

1. Leia o `AGENTS.md`. Todo agente de código (e todo humano) segue esse arquivo.
2. Pré-requisitos:
   - Python 3.11+
   - Conta no [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition)
     verificada via LinkedIn (libera internet de saída para as APIs `gov.br`)
   - Databricks CLI autenticada com o perfil `radar-dev`
   - Chave gratuita do Portal da Transparência no secret scope `radar`
   - Chave de pelo menos um provedor de LLM (Anthropic, OpenAI) ou Databricks Foundation Models
3. Execute o plano a partir da **Task 1**, em ordem. Cada tarefa termina com testes verdes e um commit.

O código que já está em `src/radar/ingestion`, `src/radar/contracts` e `src/radar/settings.py`
foi escrito antes do plano e ainda não tem testes. As Tasks 1 a 7 começam escrevendo testes de
caracterização para ele, e depois o ajustam (remoção do modo local).

## Onde roda

Não existe modo local da plataforma. Lakehouse, agentes, busca vetorial, modelos, API e
observabilidade rodam no Databricks (workspace `dev`). Na máquina e no CI rodam só os testes de
unidade, com dublês em `tests/fakes/`.

```bash
make test     # testes de unidade, sem rede
make cloud    # testes de integração no workspace dev
```
