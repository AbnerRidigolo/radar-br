"""Fixtures compartilhadas dos testes de contratos."""

from __future__ import annotations

from typing import Any

import pytest

from radar.contracts.model import DataContract, load_contract, load_contracts
from radar.settings import Settings


@pytest.fixture
def contracts(settings: Settings) -> dict[str, DataContract]:
    return load_contracts(settings.contracts_dir)


@pytest.fixture
def bcb_contract(settings: Settings) -> DataContract:
    return load_contract(settings.contracts_dir / "bcb_sgs.observacoes.yaml")


@pytest.fixture
def municipio_contract(settings: Settings) -> DataContract:
    return load_contract(settings.contracts_dir / "ibge.municipios.yaml")


@pytest.fixture
def bcb_records() -> list[dict[str, Any]]:
    """Registros no formato emitido pela fonte BCB SGS, com chaves distintas."""
    values = {"2024-01-01": "11.75", "2024-01-02": "11.75", "2024-02-01": "11.25"}
    return [
        {"series_id": 432, "series_slug": "selic_meta", "ref_date": day, "value_raw": value}
        for day, value in values.items()
    ]


@pytest.fixture
def municipio_records() -> list[dict[str, Any]]:
    """Registros no formato emitido pela fonte IBGE Localidades."""
    return [
        {
            "municipio_id": 3550308,
            "municipio_nome": "São Paulo",
            "uf_sigla": "SP",
            "uf_nome": "São Paulo",
            "regiao_sigla": "SE",
            "regiao_nome": "Sudeste",
        },
        {
            "municipio_id": 2927408,
            "municipio_nome": "Salvador",
            "uf_sigla": "BA",
            "uf_nome": "Bahia",
            "regiao_sigla": "NE",
            "regiao_nome": "Nordeste",
        },
    ]
