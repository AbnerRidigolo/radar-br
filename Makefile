# Radar BR: alvos de desenvolvimento. Veja AGENTS.md (seção Comandos).
PYTHON ?= python
TARGET ?= dev

.PHONY: install lint test cloud e2e evals bundle-validate deploy-dev

install:
	$(PYTHON) -m pip install -e ".[dev]"

lint:
	$(PYTHON) -m ruff check src tests
	$(PYTHON) -m mypy src/radar

# Cobertura medida e reportada; o --cov-fail-under=85 entra quando as Tasks 2 a 7 terminarem
# a caracterização do código legado (ativado no fim da Task 7, antes de fechar o M1).
test:
	$(PYTHON) -m pytest -m "not cloud and not slow" --cov=src/radar --cov-report=term-missing

cloud:
	$(PYTHON) -m pytest -m cloud -v

e2e:
	$(PYTHON) -m pytest -m cloud -k e2e -v

evals:
	radar evals --gate

bundle-validate:
	databricks bundle validate -t $(TARGET)

deploy-dev: bundle-validate
	databricks bundle deploy -t dev
