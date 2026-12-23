"""IBGE - API de Localidades (dimensão de municípios) e API de Agregados (SIDRA v3).

Localidades: /api/v1/localidades/municipios -> lista aninhada
             (microrregião > mesorregião > UF > região).
Agregados:   /api/v3/agregados/{agg}/periodos/{p}/variaveis/{v}?localidades=N6[all]
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

from radar.ingestion.base import Batch, ResilientClient, Source


@dataclass(frozen=True)
class AggregateSpec:
    id: int
    variable: int
    slug: str
    name: str
    level: str = "N6"
    periods: str = "-6"


def flatten_municipio(m: dict[str, Any]) -> dict[str, Any]:
    """Achata o JSON aninhado. A API às vezes devolve `microrregiao: null` (ex.: Boa Esperança
    do Norte/MT, criado em 2023) -> caímos para `regiao-imediata`."""
    micro = m.get("microrregiao") or {}
    uf = (micro.get("mesorregiao") or {}).get("UF")
    if uf is None:
        uf = ((m.get("regiao-imediata") or {}).get("regiao-intermediaria") or {}).get("UF") or {}
    regiao = uf.get("regiao") or {}
    return {
        "municipio_id": m["id"],
        "municipio_nome": m["nome"],
        "uf_sigla": uf.get("sigla"),
        "uf_nome": uf.get("nome"),
        "regiao_sigla": regiao.get("sigla"),
        "regiao_nome": regiao.get("nome"),
    }


def flatten_agregado(payload: list[dict[str, Any]], spec: AggregateSpec) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for var in payload:
        for res in var.get("resultados", []):
            for serie in res.get("series", []):
                loc = serie["localidade"]
                for periodo, valor in serie.get("serie", {}).items():
                    rows.append(
                        {
                            "aggregate_id": spec.id,
                            "variable_id": spec.variable,
                            "metric_slug": spec.slug,
                            "localidade_id": loc["id"],
                            "localidade_nivel": loc["nivel"]["id"],
                            "periodo": periodo,
                            "value_raw": valor,  # pode vir "-", "..." ou "X" (sigilo)
                        }
                    )
    return rows


class IbgeSource(Source):
    name = "ibge"

    def __init__(
        self,
        client: ResilientClient,
        localidades_url: str,
        agregados_url: str,
        aggregates: list[AggregateSpec],
    ) -> None:
        self.client = client
        self.localidades_url = localidades_url
        self.agregados_url = agregados_url.rstrip("/")
        self.aggregates = aggregates

    async def extract(self, watermarks: dict[str, str]) -> AsyncIterator[Batch]:
        # Snapshot completo: o pipeline aplica Auto CDC FROM SNAPSHOT (SCD2) para
        # registrar criação/renomeação de municípios ao longo do tempo.
        municipios = await self.client.get_json(self.localidades_url)
        yield Batch(
            source=self.name,
            entity="municipios",
            records=[flatten_municipio(m) for m in municipios],
            request={"url": self.localidades_url},
        )
        for spec in self.aggregates:
            url = (
                f"{self.agregados_url}/{spec.id}/periodos/{spec.periods}/variaveis/{spec.variable}"
            )
            payload = await self.client.get_json(url, {"localidades": f"{spec.level}[all]"})
            rows = flatten_agregado(payload, spec)
            yield Batch(
                source=self.name,
                entity=spec.slug,
                records=rows,
                request={"aggregate": spec.id, "variable": spec.variable},
                high_watermark=max((r["periodo"] for r in rows), default=None),
            )
