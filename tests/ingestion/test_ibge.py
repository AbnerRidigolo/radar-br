"""Caracterização da fonte IBGE: achatamento de municípios e de agregados do SIDRA."""

from __future__ import annotations

from typing import Any

from radar.ingestion.base import ResilientClient
from radar.ingestion.ibge import AggregateSpec, IbgeSource, flatten_agregado, flatten_municipio
from tests.fakes.http import replay_transport

LOCALIDADES_URL = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"
AGREGADOS_URL = "https://servicodados.ibge.gov.br/api/v3/agregados"
SPEC = AggregateSpec(6579, 9324, "populacao_estimada", "População residente estimada")

# Caso real: município criado em 2023, que a API devolve sem microrregião.
MUNICIPIO_SEM_MICRO: dict[str, Any] = {
    "id": 5101837,
    "nome": "Boa Esperança do Norte",
    "microrregiao": None,
    "regiao-imediata": {
        "id": 510010,
        "nome": "Sorriso",
        "regiao-intermediaria": {
            "id": 5103,
            "nome": "Sinop",
            "UF": {
                "id": 51,
                "sigla": "MT",
                "nome": "Mato Grosso",
                "regiao": {"id": 5, "sigla": "CO", "nome": "Centro-Oeste"},
            },
        },
    },
}

PAYLOAD: list[dict[str, Any]] = [
    {
        "id": "9324",
        "variavel": "População residente estimada",
        "unidade": "Pessoas",
        "resultados": [
            {
                "classificacoes": [],
                "series": [
                    {
                        "localidade": {
                            "id": "5101837",
                            "nivel": {"id": "N6", "nome": "Município"},
                            "nome": "Boa Esperança do Norte - MT",
                        },
                        "serie": {"2021": "...", "2024": "5877"},
                    }
                ],
            }
        ],
    }
]


def test_flatten_municipio_with_null_microrregiao() -> None:
    row = flatten_municipio(MUNICIPIO_SEM_MICRO)
    assert row["uf_sigla"] == "MT" and row["regiao_sigla"] == "CO"


def test_flatten_agregado_keeps_sidra_markers_raw() -> None:
    assert {"value_raw": "..."}.items() <= flatten_agregado(PAYLOAD, SPEC)[0].items()


async def test_replayed_extract_yields_municipios_and_aggregates() -> None:
    async with ResilientClient(transport=replay_transport()) as client:
        source = IbgeSource(client, LOCALIDADES_URL, AGREGADOS_URL, [SPEC])
        municipios, populacao = [batch async for batch in source.extract({})]
    assert municipios.entity == "municipios"
    assert len(municipios.records) == 50
    assert all(r["uf_sigla"] and r["regiao_sigla"] for r in municipios.records)
    assert municipios.high_watermark is None  # snapshot completo, sem watermark
    assert populacao.entity == "populacao_estimada"
    assert len(populacao.records) == 50 * 7  # 50 municípios × anos de 2019 a 2025
    assert populacao.high_watermark == "2025"
