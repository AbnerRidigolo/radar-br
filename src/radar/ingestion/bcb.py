"""Banco Central - SGS (Sistema Gerenciador de Séries Temporais).

Endpoint: /dados/serie/bcdata.sgs.{id}/dados
Parâmetros: formato=json, dataInicial=dd/MM/aaaa, dataFinal=dd/MM/aaaa
Resposta: [{"data": "02/01/2024", "valor": "11.75"}, ...]

Detalhes que importam em produção:
- Séries diárias são limitadas a 10 anos por chamada -> fatiamos em janelas.
- O BCB revisa valores retroativamente (ex.: IBC-Br). Por isso a carga incremental
  reabre uma janela de `lookback_days` e o silver usa Auto CDC (SCD1) por (série, data).
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

from radar.ingestion.base import Batch, ResilientClient, Source


@dataclass(frozen=True)
class SeriesSpec:
    id: int
    slug: str
    name: str
    unit: str
    freq: str


def date_windows(start: date, end: date, max_years: int) -> list[tuple[date, date]]:
    """Fatia [start, end] em janelas de no máximo `max_years` anos (limite do SGS)."""
    if start > end:
        return []
    windows: list[tuple[date, date]] = []
    cur = start
    while cur <= end:
        try:
            nxt = cur.replace(year=cur.year + max_years) - timedelta(days=1)
        except ValueError:  # 29/02 sem par no ano final: a janela fecha em 28/02
            nxt = date(cur.year + max_years, 2, 28)
        windows.append((cur, min(nxt, end)))
        cur = min(nxt, end) + timedelta(days=1)
    return windows


def parse_sgs_record(raw: dict[str, Any], spec: SeriesSpec) -> dict[str, Any]:
    return {
        "series_id": spec.id,
        "series_slug": spec.slug,
        "ref_date": datetime.strptime(raw["data"], "%d/%m/%Y").date().isoformat(),
        "value_raw": raw.get("valor"),
    }


class BcbSgsSource(Source):
    name = "bcb_sgs"

    def __init__(
        self,
        client: ResilientClient,
        base_url: str,
        series: list[SeriesSpec],
        start_date: date,
        max_window_years: int = 10,
        lookback_days: int = 120,
        today: date | None = None,
    ) -> None:
        self.client = client
        self.base_url = base_url.rstrip("/")
        self.series = series
        self.start_date = start_date
        self.max_window_years = max_window_years
        self.lookback_days = lookback_days
        self.today = today or date.today()

    def _start_for(self, spec: SeriesSpec, watermarks: dict[str, str]) -> date:
        wm = watermarks.get(spec.slug)
        if not wm:
            return self.start_date
        return max(self.start_date, date.fromisoformat(wm) - timedelta(days=self.lookback_days))

    async def _fetch_series(self, spec: SeriesSpec, watermarks: dict[str, str]) -> Batch:
        url = f"{self.base_url}/bcdata.sgs.{spec.id}/dados"
        windows = date_windows(self._start_for(spec, watermarks), self.today, self.max_window_years)
        pages = await asyncio.gather(
            *[
                self.client.get_json(
                    url,
                    {
                        "formato": "json",
                        "dataInicial": a.strftime("%d/%m/%Y"),
                        "dataFinal": b.strftime("%d/%m/%Y"),
                    },
                )
                for a, b in windows
            ]
        )
        records = [parse_sgs_record(r, spec) for page in pages for r in (page or [])]
        hwm = max((r["ref_date"] for r in records), default=None)
        return Batch(
            source=self.name,
            entity=spec.slug,
            records=records,
            request={"series_id": spec.id, "windows": len(windows)},
            high_watermark=hwm,
        )

    async def extract(self, watermarks: dict[str, str]) -> AsyncIterator[Batch]:
        tasks = [asyncio.create_task(self._fetch_series(s, watermarks)) for s in self.series]
        for fut in asyncio.as_completed(tasks):
            yield await fut
