"""Contratos versionados em contracts/ e registro entidade → contrato."""

from __future__ import annotations

import pytest

from radar.contracts.model import DataContract, load_contracts
from radar.contracts.registry import contract_for
from radar.settings import Settings


@pytest.fixture
def contracts(settings: Settings) -> dict[str, DataContract]:
    return load_contracts(settings.contracts_dir)


def test_contract_for_maps_every_bcb_series(contracts):
    assert contract_for("bcb_sgs", "ipca_12m", contracts).id == "bcb_sgs.observacoes"


@pytest.mark.parametrize(
    ("source", "entity"),
    [
        ("ibge", "municipios"),
        ("ibge", "populacao_estimada"),
        ("transparencia", "despesas_por_orgao"),
    ],
)
def test_contract_for_other_sources_uses_source_and_entity(contracts, source, entity):
    assert contract_for(source, entity, contracts).id == f"{source}.{entity}"


def test_contract_for_missing_contract_raises_key_error(contracts):
    with pytest.raises(KeyError, match=r"ibge\.inexistente"):
        contract_for("ibge", "inexistente", contracts)


def test_all_repo_contracts_load_and_have_quality(settings):
    cs = load_contracts(settings.contracts_dir)
    assert set(cs) == {
        "bcb_sgs.observacoes",
        "ibge.municipios",
        "ibge.populacao_estimada",
        "transparencia.despesas_por_orgao",
    }
    assert all(c.quality for c in cs.values())
