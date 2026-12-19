"""Orquestra a extração de todas as fontes para o landing zone.

Em produção roda como task de um Lakeflow Job (ver resources/jobs.yml) e grava
em /Volumes/<catalog>/landing/raw. Localmente grava em .radar/landing.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import yaml

from radar.ingestion.base import LandingWriter, ResilientClient, Source, WatermarkStore
from radar.ingestion.bcb import BcbSgsSource, SeriesSpec
from radar.ingestion.ibge import AggregateSpec, IbgeSource
from radar.ingestion.offline import offline_transport
from radar.ingestion.transparencia import EndpointSpec, TransparenciaSource
from radar.settings import Settings, get_settings

log = logging.getLogger(__name__)


def load_source_catalog(settings: Settings) -> dict[str, Any]:
    return yaml.safe_load((settings.config_dir / "sources.yaml").read_text())


def build_sources(
    settings: Settings,
    *,
    only: set[str] | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    start_date: date | None = None,
    today: date | None = None,
) -> tuple[list[Source], list[ResilientClient]]:
    cat = load_source_catalog(settings)
    sources: list[Source] = []
    clients: list[ResilientClient] = []

    def client(**kw: Any) -> ResilientClient:
        c = ResilientClient(
            concurrency=settings.http_concurrency,
            timeout_s=settings.http_timeout_s,
            transport=transport,
            **kw,
        )
        clients.append(c)
        return c

    if not only or "bcb_sgs" in only:
        bcb = cat["bcb_sgs"]
        sources.append(
            BcbSgsSource(
                client(),
                bcb["base_url"],
                [SeriesSpec(**s) for s in bcb["series"]],
                start_date=start_date or date.fromisoformat(bcb["start_date"]),
                max_window_years=bcb["max_window_years"],
                today=today,
            )
        )
    if not only or "ibge" in only:
        ib = cat["ibge"]
        sources.append(
            IbgeSource(
                client(),
                ib["localidades_url"],
                ib["agregados_url"],
                [AggregateSpec(**a) for a in ib["aggregates"]],
            )
        )
    if not only or "transparencia" in only:
        tr = cat["transparencia"]
        key = settings.transparencia_api_key
        if key is None and transport is None:
            log.warning("TRANSPARENCIA_API_KEY ausente; pulando Portal da Transparência")
        else:
            sources.append(
                TransparenciaSource(
                    client(
                        rate_per_min=tr["rate_limit_per_min"],
                        headers={tr["auth_header"]: key.get_secret_value() if key else "offline"},
                    ),
                    tr["base_url"],
                    [EndpointSpec(**e) for e in tr["endpoints"]],
                )
            )
    return sources, clients


async def run_ingestion(
    settings: Settings | None = None,
    *,
    offline: bool = False,
    only: set[str] | None = None,
    start_date: date | None = None,
    today: date | None = None,
    landing_root: Path | None = None,
) -> dict[str, Any]:
    settings = settings or get_settings()
    root = landing_root or settings.landing_root
    transport = offline_transport() if offline else None
    sources, clients = build_sources(
        settings, only=only, transport=transport, start_date=start_date, today=today
    )
    writer = LandingWriter(root)
    wm = WatermarkStore(root)
    try:
        for src in sources:
            async for batch in src.extract(wm.load(src.name)):
                writer.write(batch)
                if batch.high_watermark:
                    wm.save(src.name, batch.entity, batch.high_watermark)
                log.info("%s/%s: %d registros", batch.source, batch.entity, len(batch.records))
    finally:
        await asyncio.gather(*(c.aclose() for c in clients))
    manifest = writer.write_manifest()
    return {
        "run_id": writer.run_id,
        "manifest": str(manifest),
        "rows": sum(m["rows"] for m in writer.manifest),
        "entities": len(writer.manifest),
    }
