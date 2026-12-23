"""Registro: qual contrato vale para cada entidade ingerida."""

from __future__ import annotations

from radar.contracts.model import DataContract

# Fontes em que todas as entidades compartilham um único contrato (uma linha por série e data).
_SHARED_CONTRACTS = {"bcb_sgs": "bcb_sgs.observacoes"}


def contract_for(source: str, entity: str, contracts: dict[str, DataContract]) -> DataContract:
    """Contrato da entidade; `KeyError` com o id procurado se não existir."""
    return contracts[_SHARED_CONTRACTS.get(source, f"{source}.{entity}")]
