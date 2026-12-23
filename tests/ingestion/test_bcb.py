"""Caracterização da fonte BCB SGS: janelas de 10 anos, parsing e carga incremental."""

from __future__ import annotations

from datetime import date

import httpx
from tests.fakes.http import replay_transport

from radar.ingestion.base import ResilientClient
from radar.ingestion.bcb import BcbSgsSource, SeriesSpec, date_windows, parse_sgs_record

BASE_URL = "https://api.bcb.gov.br/dados/serie"
SELIC = SeriesSpec(432, "selic_meta", "Taxa Selic - meta Copom", "% a.a.", "daily")
SERIES = [
    SELIC,
    SeriesSpec(11, "selic_diaria", "Taxa Selic diária", "% a.d.", "daily"),
    SeriesSpec(12, "cdi_diario", "CDI diário", "% a.d.", "daily"),
    SeriesSpec(1, "dolar_venda", "Dólar americano (venda) - PTAX", "R$/US$", "daily"),
    SeriesSpec(433, "ipca_mensal", "IPCA - variação mensal", "% a.m.", "monthly"),
    SeriesSpec(13522, "ipca_12m", "IPCA - acumulado 12 meses", "%", "monthly"),
    SeriesSpec(24363, "ibc_br", "IBC-Br - índice dessazonalizado", "índice", "monthly"),
    SeriesSpec(24369, "desemprego_pnad", "Taxa de desocupação - PNAD", "%", "monthly"),
]


def test_windows_respect_10_year_limit() -> None:
    w = date_windows(date(2000, 1, 1), date(2024, 12, 31), 10)
    assert w[0] == (date(2000, 1, 1), date(2009, 12, 31))
    assert len(w) == 3
    assert w[-1][1] == date(2024, 12, 31)


def test_windows_empty_when_start_after_end() -> None:
    assert date_windows(date(2025, 1, 2), date(2025, 1, 1), 10) == []


def test_windows_leap_day_start() -> None:
    # 10 anos a partir de 29/02/2016 terminam em 28/02/2026 (dia anterior a 01/03/2026)
    assert date_windows(date(2016, 2, 29), date(2030, 1, 1), 10)[0][1] == date(2026, 2, 28)


def test_parse_converts_br_date() -> None:
    record = parse_sgs_record({"data": "02/01/2024", "valor": "11.75"}, SELIC)
    assert record["ref_date"] == "2024-01-02"


async def test_incremental_reopens_lookback_window() -> None:
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(request.url.params["dataInicial"])
        return httpx.Response(200, json=[{"data": "03/06/2024", "valor": "10.50"}])

    async with ResilientClient(transport=httpx.MockTransport(handler)) as client:
        source = BcbSgsSource(
            client, BASE_URL, [SELIC], start_date=date(2010, 1, 1), today=date(2024, 6, 30)
        )
        async for _ in source.extract({"selic_meta": "2024-06-01"}):
            pass
    assert requested[0] == "02/02/2024"  # 120 dias antes do watermark


async def test_replayed_extract_all_series_with_watermark() -> None:
    async with ResilientClient(transport=replay_transport()) as client:
        source = BcbSgsSource(
            client, BASE_URL, SERIES, start_date=date(2010, 1, 1), today=date(2024, 6, 30)
        )
        batches = [batch async for batch in source.extract({})]
    assert {b.entity for b in batches} == {s.slug for s in SERIES}
    assert len(batches) == 8
    for batch in batches:
        assert batch.high_watermark == max(r["ref_date"] for r in batch.records)
