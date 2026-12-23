"""Portal da Transparência - API de dados (exige chave gratuita no header `chave-api-dados`).

Paginação por `pagina=1..N` até vir lista vazia. Rate limit documentado: 90 req/min
durante o dia, por isso o cliente usa token bucket a 80 req/min.
"""

from __future__ import annotations

import itertools
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

from radar.ingestion.base import Batch, ResilientClient, Source


@dataclass(frozen=True)
class EndpointSpec:
    slug: str
    path: str
    params: dict[str, list[Any]] = field(default_factory=dict)
    paginated: bool = True
    max_pages: int = 500


def expand_params(params: dict[str, list[Any]]) -> list[dict[str, Any]]:
    """Produto cartesiano: {ano:[23,24], orgao:[a,b]} -> 4 combinações."""
    if not params:
        return [{}]
    keys = list(params)
    return [dict(zip(keys, combo, strict=True)) for combo in itertools.product(*params.values())]


def parse_brl(value: str | None) -> float | None:
    """'1.234.567,89' -> 1234567.89. O Portal devolve valores monetários como texto pt-BR."""
    if value in (None, "", "-"):
        return None
    return float(str(value).replace(".", "").replace(",", "."))


class TransparenciaSource(Source):
    name = "transparencia"

    def __init__(self, client: ResilientClient, base_url: str, endpoints: list[EndpointSpec]):
        self.client = client
        self.base_url = base_url.rstrip("/")
        self.endpoints = endpoints

    async def _paginate(self, spec: EndpointSpec, params: dict[str, Any]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for page in range(1, spec.max_pages + 1):
            data = await self.client.get_json(
                f"{self.base_url}{spec.path}", {**params, "pagina": page}
            )
            if not data:
                break
            rows.extend(data)
            if not spec.paginated:
                break
        return rows

    async def extract(self, watermarks: dict[str, str]) -> AsyncIterator[Batch]:
        for spec in self.endpoints:
            for params in expand_params(spec.params):
                rows = await self._paginate(spec, params)
                yield Batch(source=self.name, entity=spec.slug, records=rows, request=params)
