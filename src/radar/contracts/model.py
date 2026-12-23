"""Contratos de dados (inspirados no Open Data Contract Standard).

Um contrato é a fonte única da verdade para:
  1. schema esperado de cada entidade (drift = desvio do contrato);
  2. expectations do pipeline (as regras `quality` viram @dp.expect_all_or_drop);
  3. documentação que alimenta o RAG do agente analista;
  4. classificação de PII que alimenta os guardrails.
"""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field, model_validator

Action = Literal["warn", "drop", "fail"]


class ColType(StrEnum):
    STRING = "string"
    INT = "int"
    BIGINT = "bigint"
    DOUBLE = "double"
    DECIMAL = "decimal(18,6)"
    DATE = "date"
    TIMESTAMP = "timestamp"
    BOOLEAN = "boolean"


class Column(BaseModel):
    name: str
    type: ColType
    description: str
    nullable: bool = True
    pii: bool = False
    allowed_values: list[Any] | None = None
    example: Any = None


class QualityRule(BaseModel):
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    expression: str  # expressão SQL booleana por linha
    action: Action = "drop"


class Freshness(BaseModel):
    column: str
    max_delay_hours: int


class DataContract(BaseModel):
    """Contrato de uma entidade, versão semântica para evolução controlada."""

    id: str = Field(pattern=r"^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")  # fonte.entidade
    version: str = Field(pattern=r"^\d+\.\d+\.\d+$")
    owner: str
    description: str
    source_url: str | None = None
    primary_key: list[str]
    columns: list[Column]
    quality: list[QualityRule] = Field(default_factory=list)
    freshness: Freshness | None = None
    tags: list[str] = Field(default_factory=list)

    @property
    def source(self) -> str:
        return self.id.split(".")[0]

    @property
    def entity(self) -> str:
        return self.id.split(".")[1]

    @model_validator(mode="after")
    def _pk_exists(self) -> DataContract:
        names = {c.name for c in self.columns}
        missing = [k for k in self.primary_key if k not in names]
        if missing:
            raise ValueError(f"primary_key referencia colunas inexistentes: {missing}")
        return self

    def column(self, name: str) -> Column | None:
        return next((c for c in self.columns if c.name == name), None)

    def expectations(self, action: Action) -> dict[str, str]:
        """Regras no formato aceito por dp.expect_all_* ."""
        rules = {r.name: r.expression for r in self.quality if r.action == action}
        if action == "drop":
            for k in self.primary_key:
                rules.setdefault(f"pk_{k}_not_null", f"{k} IS NOT NULL")
        return rules

    def to_markdown(self) -> str:
        """Representação usada como documento no índice RAG."""
        lines = [
            f"# {self.id} (v{self.version})",
            self.description,
            f"Dono: {self.owner}. Chave: {', '.join(self.primary_key)}.",
        ]
        if self.source_url:
            lines.append(f"Fonte: {self.source_url}")
        lines.append("\n| coluna | tipo | descrição |\n|---|---|---|")
        lines += [f"| {c.name} | {c.type.value} | {c.description} |" for c in self.columns]
        if self.quality:
            rules = "; ".join(f"{r.name}: {r.expression}" for r in self.quality)
            lines.append(f"\nRegras de qualidade: {rules}")
        return "\n".join(lines)

    def to_yaml(self) -> str:
        data = self.model_dump(mode="json", exclude_none=True)
        return yaml.safe_dump(data, sort_keys=False, allow_unicode=True)


def load_contract(path: Path) -> DataContract:
    return DataContract.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))


def load_contracts(directory: Path) -> dict[str, DataContract]:
    return {c.id: c for c in (load_contract(p) for p in sorted(directory.glob("*.yaml")))}
