"""Caracterização da fonte Transparência: parâmetros, valores pt-BR, paginação e chave."""

from __future__ import annotations

import httpx
import pytest

from radar.ingestion.base import ResilientClient
from radar.ingestion.transparencia import (
    EndpointSpec,
    TransparenciaSource,
    expand_params,
    parse_brl,
)
from tests.fakes.http import replay_transport

BASE_URL = "https://api.portaldatransparencia.gov.br/api-de-dados"
DESPESAS = EndpointSpec(
    slug="despesas_por_orgao",
    path="/despesas/por-orgao",
    params={"ano": [2023, 2024], "orgaoSuperior": ["26000", "36000", "52000"]},
)


def recording_transport(requests: list[httpx.Request]) -> httpx.MockTransport:
    """`replay_transport()` que também anota cada requisição recebida."""
    replay = replay_transport()

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return await replay.handle_async_request(request)

    return httpx.MockTransport(handler)


def test_expand_params_cartesian() -> None:
    assert len(expand_params({"ano": [2023, 2024], "orgao": ["a", "b", "c"]})) == 6


@pytest.mark.parametrize(
    "raw,expected",
    [("1.234.567,89", 1234567.89), ("0,50", 0.5), ("-", None), ("", None), (None, None)],
)
def test_parse_brl(raw: str | None, expected: float | None) -> None:
    assert parse_brl(raw) == expected


async def test_paginates_until_empty_page() -> None:
    requests: list[httpx.Request] = []
    async with ResilientClient(
        transport=recording_transport(requests), headers={"chave-api-dados": "teste"}
    ) as client:
        source = TransparenciaSource(client, BASE_URL, [DESPESAS])
        batches = [batch async for batch in source.extract({})]
    assert [len(b.records) for b in batches] == [20] * 6  # 2 páginas × 10 linhas por combinação
    assert [b.request for b in batches] == expand_params(DESPESAS.params)
    # a 3ª página de cada combinação vem vazia e encerra a paginação
    assert [r.url.params["pagina"] for r in requests] == ["1", "2", "3"] * 6


async def test_missing_key_header_gets_401() -> None:
    requests: list[httpx.Request] = []
    async with ResilientClient(transport=recording_transport(requests)) as client:
        source = TransparenciaSource(client, BASE_URL, [DESPESAS])
        with pytest.raises(httpx.HTTPStatusError) as exc_info:
            [batch async for batch in source.extract({})]
    assert exc_info.value.response.status_code == 401
    assert len(requests) == 1  # erro de credencial não é repetido
