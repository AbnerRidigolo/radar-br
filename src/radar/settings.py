"""Configuração central (12-factor): tudo vem de variáveis de ambiente ou .env.

`RADAR_MODE=local` roda a plataforma inteira na máquina (DuckDB + arquivos), o que
permite testes e demos sem workspace Databricks. `RADAR_MODE=databricks` usa
Unity Catalog, SQL Warehouse, Vector Search e Model Serving.
"""

from __future__ import annotations

from enum import StrEnum
from functools import lru_cache
from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _resource_dir(name: str) -> Path:
    """Acha config/ e contracts/ tanto no repo quanto no wheel instalado."""
    repo = PROJECT_ROOT / name
    if repo.exists():
        return repo
    return Path(__file__).resolve().parent / f"_{name}"


class Mode(StrEnum):
    LOCAL = "local"
    DATABRICKS = "databricks"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="RADAR_", env_file=".env", extra="ignore")

    mode: Mode = Mode.LOCAL

    # Lakehouse
    catalog: str = "radar"
    schema_bronze: str = "bronze"
    schema_silver: str = "silver"
    schema_gold: str = "gold"
    landing_volume: str = "/Volumes/radar/landing/raw"
    local_data_dir: Path = PROJECT_ROOT / ".radar"

    # Databricks
    databricks_host: str | None = Field(default=None, alias="DATABRICKS_HOST")
    databricks_token: SecretStr | None = Field(default=None, alias="DATABRICKS_TOKEN")
    warehouse_id: str | None = None
    vector_search_endpoint: str = "radar-vs"
    vector_index: str = "radar.gold.catalog_docs_index"

    # Fontes
    transparencia_api_key: SecretStr | None = Field(default=None, alias="TRANSPARENCIA_API_KEY")
    http_concurrency: int = 4
    http_timeout_s: float = 30.0

    # LLM
    llm_router_config: Path = _resource_dir("config") / "litellm_router.yaml"
    llm_budget_usd_per_run: float = 0.50
    llm_offline: bool = False  # força o LLM determinístico de teste

    # Agentes
    sql_row_limit: int = 500
    sql_allowed_schemas: tuple[str, ...] = ("gold", "silver")
    max_self_heal_attempts: int = 3

    # Observabilidade
    mlflow_experiment: str = "/Shared/radar-br/agents"

    @property
    def config_dir(self) -> Path:
        return _resource_dir("config")

    @property
    def contracts_dir(self) -> Path:
        return _resource_dir("contracts")

    @property
    def landing_root(self) -> Path:
        if self.mode is Mode.LOCAL:
            return self.local_data_dir / "landing"
        return Path(self.landing_volume)

    @property
    def duckdb_path(self) -> Path:
        return self.local_data_dir / "lakehouse.duckdb"

    def fq(self, layer: str, table: str) -> str:
        """Nome totalmente qualificado de uma tabela por camada."""
        schema = getattr(self, f"schema_{layer}")
        if self.mode is Mode.LOCAL:
            return f"{schema}.{table}"
        return f"{self.catalog}.{schema}.{table}"


@lru_cache
def get_settings() -> Settings:
    return Settings()
