"""Orquestra a extração de todas as fontes para o landing zone.

Em produção roda como task de um Lakeflow Job (ver resources/jobs.yml) e grava
em /Volumes/<catalog>/landing/raw. Cada lote passa pelo gate de drift antes de ser
gravado: drift que quebra o contrato vai para `_quarantine/`.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import yaml
from pydantic import BaseModel

from radar.contracts.drift import DriftReport, detect_drift
from radar.contracts.model import load_contracts
from radar.contracts.registry import contract_for
from radar.ingestion.base import LandingWriter, ResilientClient, Source, WatermarkStore
from radar.ingestion.bcb import BcbSgsSource, SeriesSpec
from radar.ingestion.ibge import AggregateSpec, IbgeSource
from radar.ingestion.transparencia import EndpointSpec, TransparenciaSource
from radar.settings import Settings

log = logging.getLogger(__name__)


class IngestionResult(BaseModel):
    """Resumo de uma execução. `rows` e `entities` contam só o que entrou no landing."""

    run_id: str
    manifest: Path
    rows: int
    entities: int
    drift: list[DriftReport]  # lotes em quarentena


def load_source_catalog(settings: Settings) -> dict[str, Any]:
    return yaml.safe_load((settings.config_dir / "sources.yaml").read_text(encoding="utf-8"))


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
                        headers={tr["auth_header"]: key.get_secret_value() if key else "replay"},
                    ),
                    tr["base_url"],
                    [EndpointSpec(**e) for e in tr["endpoints"]],
                )
            )
    return sources, clients


async def run_ingestion(
    settings: Settings,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    only: set[str] | None = None,
    start_date: date | None = None,
    today: date | None = None,
) -> IngestionResult:
    """Extrai as fontes para o landing. `transport=None` usa a rede real."""
    root = settings.landing_root
    contracts = load_contracts(settings.contracts_dir)
    sources, clients = build_sources(
        settings, only=only, transport=transport, start_date=start_date, today=today
    )
    writer = LandingWriter(root)
    wm = WatermarkStore(root)
    drift: list[DriftReport] = []
    try:
        for src in sources:
            async for batch in src.extract(wm.load(src.name)):
                if not batch.records:  # sem linhas, toda coluna pareceria ausente
                    log.info("%s/%s: lote vazio", batch.source, batch.entity)
                    continue
                contract = contract_for(batch.source, batch.entity, contracts)
                report = detect_drift(contract, batch.records)
                if report.is_breaking:
                    path = writer.quarantine(batch, report)
                    drift.append(report)
                    log.error("%s em quarentena (%s): %s", batch.entity, path, report.summary())
                    continue  # sem avançar o watermark: a próxima execução pede tudo de novo
                if report.has_drift:
                    log.warning("%s: %s", batch.entity, report.summary())
                writer.write(batch)
                if batch.high_watermark:
                    wm.save(src.name, batch.entity, batch.high_watermark)
                log.info("%s/%s: %d registros", batch.source, batch.entity, len(batch.records))
    finally:
        await asyncio.gather(*(c.aclose() for c in clients))
    manifest = writer.write_manifest()
    return IngestionResult(
        run_id=writer.run_id,
        manifest=manifest,
        rows=sum(m["rows"] for m in writer.manifest),
        entities=len(writer.manifest),
        drift=drift,
    )
