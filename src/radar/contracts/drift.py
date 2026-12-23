"""Detecção de schema drift e validação de registros contra o contrato.

Roda (a) no landing, antes do pipeline, como *gate* barato; (b) dentro do HealingFlow,
quando um update do pipeline falha e precisamos explicar o porquê ao agente.
"""

from __future__ import annotations

from collections import Counter
from datetime import date, datetime
from typing import Any

from pydantic import BaseModel, Field

from radar.contracts.model import ColType, DataContract

_META = {"_run_id", "_ingested_at", "_request", "_rescued_data"}


def infer_type(value: Any) -> ColType | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return ColType.BOOLEAN
    if isinstance(value, int):
        return ColType.BIGINT
    if isinstance(value, float):
        return ColType.DOUBLE
    if isinstance(value, str):
        try:
            date.fromisoformat(value)
            return ColType.DATE
        except ValueError:
            pass
        try:
            datetime.fromisoformat(value)
            return ColType.TIMESTAMP
        except ValueError:
            return ColType.STRING
    return ColType.STRING


_COMPATIBLE = {
    ColType.INT: {ColType.INT, ColType.BIGINT},
    ColType.BIGINT: {ColType.INT, ColType.BIGINT},
    ColType.DOUBLE: {ColType.DOUBLE, ColType.BIGINT, ColType.INT},
    ColType.DECIMAL: {ColType.DOUBLE, ColType.BIGINT, ColType.INT, ColType.STRING},
    ColType.DATE: {ColType.DATE},
    ColType.TIMESTAMP: {ColType.TIMESTAMP, ColType.DATE},
    ColType.STRING: set(ColType),  # string aceita tudo (raw)
    ColType.BOOLEAN: {ColType.BOOLEAN},
}


class DriftReport(BaseModel):
    contract_id: str
    rows_checked: int
    new_columns: list[str] = Field(default_factory=list)
    missing_columns: list[str] = Field(default_factory=list)
    type_changes: dict[str, dict[str, str]] = Field(default_factory=dict)
    null_violations: dict[str, int] = Field(default_factory=dict)
    allowed_value_violations: dict[str, list[Any]] = Field(default_factory=dict)
    duplicate_keys: int = 0

    @property
    def is_breaking(self) -> bool:
        return bool(self.missing_columns or self.type_changes or self.null_violations)

    @property
    def has_drift(self) -> bool:
        return self.is_breaking or bool(self.new_columns or self.allowed_value_violations)

    def summary(self) -> str:
        if not self.has_drift and not self.duplicate_keys:
            return f"{self.contract_id}: OK ({self.rows_checked} linhas)"
        parts = [f"{self.contract_id}: {'BREAKING' if self.is_breaking else 'aditivo'}"]
        if self.new_columns:
            parts.append(f"colunas novas={self.new_columns}")
        if self.missing_columns:
            parts.append(f"colunas ausentes={self.missing_columns}")
        if self.type_changes:
            parts.append(f"tipos={self.type_changes}")
        if self.null_violations:
            parts.append(f"nulos={self.null_violations}")
        if self.allowed_value_violations:
            parts.append(f"valores fora do domínio={self.allowed_value_violations}")
        if self.duplicate_keys:
            parts.append(f"chaves duplicadas={self.duplicate_keys}")
        return "; ".join(parts)


def detect_drift(contract: DataContract, records: list[dict[str, Any]]) -> DriftReport:
    observed: dict[str, Counter[ColType]] = {}
    bad_values: dict[str, set[Any]] = {}
    keys: Counter[tuple[Any, ...]] = Counter()

    for r in records:
        for k, v in r.items():
            if k in _META:
                continue
            t = infer_type(v)
            observed.setdefault(k, Counter())
            if t:
                observed[k][t] += 1
        keys[tuple(r.get(k) for k in contract.primary_key)] += 1
        for col in contract.columns:
            value = r.get(col.name)
            if col.allowed_values is not None and value not in (None, *col.allowed_values):
                bad_values.setdefault(col.name, set()).add(value)

    expected = {c.name: c for c in contract.columns}
    report = DriftReport(contract_id=contract.id, rows_checked=len(records))
    report.new_columns = sorted(set(observed) - set(expected))
    report.missing_columns = sorted(
        n for n, c in expected.items() if n not in observed and not c.nullable
    )
    for name, col in expected.items():
        types = observed.get(name)
        if types:
            dominant = types.most_common(1)[0][0]
            if dominant not in _COMPATIBLE[col.type]:
                report.type_changes[name] = {"expected": col.type.value, "observed": dominant.value}
        # Chave ausente equivale a nulo; ausente em todos os registros já é missing_columns.
        if not col.nullable and name in observed:
            nulls = sum(r.get(name) is None for r in records)
            if nulls:
                report.null_violations[name] = nulls
    report.allowed_value_violations = {k: sorted(map(str, v))[:10] for k, v in bad_values.items()}
    report.duplicate_keys = sum(n - 1 for n in keys.values() if n > 1)
    return report
