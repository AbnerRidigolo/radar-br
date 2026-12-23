"""Runner de ingestão: landing de todas as fontes, carga incremental, gate de drift e quarentena."""

from __future__ import annotations

import inspect
import io
import json
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pytest

from radar.contracts.drift import DriftReport
from radar.ingestion import bcb
from radar.ingestion.base import TokenBucket, WatermarkStore
from radar.ingestion.runner import IngestionResult, load_source_catalog, run_ingestion
from radar.settings import Settings
from tests.fakes.http import replay_transport

START = date(2024, 1, 1)
TODAY = date(2024, 12, 31)


def _landed(root: Path) -> list[Path]:
    """Arquivos que o Auto Loader enxerga (fora da quarentena)."""
    return sorted(root.glob("source=*/**/*.jsonl"))


def _rows(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _windows_by_entity(root: Path, run_id: str) -> dict[str, int]:
    files = [p for p in _landed(root) if p.name.startswith(run_id)]
    return {p.parent.parent.name: _rows(p)[0]["_request"]["windows"] for p in files}


@pytest.fixture
def no_rate_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sem espera do token bucket (coberto em test_base.py): 27 requisições levariam ~10 s."""

    async def acquire(_self: TokenBucket) -> None:
        return None

    monkeypatch.setattr(TokenBucket, "acquire", acquire)


async def test_replayed_run_lands_all_entities(settings: Settings, no_rate_limit: None) -> None:
    r = await run_ingestion(settings, transport=replay_transport(), start_date=START, today=TODAY)
    assert isinstance(r, IngestionResult)
    assert r.entities == 8 + 2 + 9 and r.rows > 0 and r.manifest.exists()
    landed = _landed(settings.landing_root)
    assert len(landed) == r.entities
    assert sum(len(_rows(p)) for p in landed) == r.rows
    assert r.drift == []


async def test_second_run_is_incremental(settings: Settings) -> None:
    async def run() -> IngestionResult:
        return await run_ingestion(
            settings,
            transport=replay_transport(),
            only={"bcb_sgs"},
            start_date=date(2010, 1, 1),
            today=TODAY,
        )

    first, second = await run(), await run()

    before = _windows_by_entity(settings.landing_root, first.run_id)
    after = _windows_by_entity(settings.landing_root, second.run_id)
    assert len(before) == 8 and set(before.values()) == {2}  # 15 anos em janelas de 10
    assert after == dict.fromkeys(before, 1)  # só a janela de lookback
    assert second.rows < first.rows


async def test_breaking_drift_goes_to_quarantine(
    settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    parse = bcb.parse_sgs_record

    def drifted(raw: dict[str, Any], spec: bcb.SeriesSpec) -> dict[str, Any]:
        record = parse(raw, spec)
        if spec.slug == "selic_meta":
            record["ref_date"] = int(record["ref_date"].replace("-", ""))
        return record

    monkeypatch.setattr(bcb, "parse_sgs_record", drifted)
    r = await run_ingestion(
        settings, transport=replay_transport(), only={"bcb_sgs"}, start_date=START, today=TODAY
    )

    assert len(r.drift) == 1 and r.drift[0].is_breaking
    assert r.drift[0].type_changes == {"ref_date": {"expected": "date", "observed": "bigint"}}
    root = settings.landing_root
    [quarantined] = (root / "_quarantine").rglob("*.jsonl")
    assert "source=bcb_sgs/entity=selic_meta" in quarantined.as_posix()
    assert len(_rows(quarantined)) == r.drift[0].rows_checked
    report = quarantined.with_suffix(".drift.json").read_text(encoding="utf-8")
    assert DriftReport.model_validate_json(report) == r.drift[0]
    # As outras séries seguem; a quarentena não conta no resultado nem avança o watermark.
    assert r.entities == 7 == len(_landed(root))
    assert not list(root.glob("source=bcb_sgs/entity=selic_meta/**/*.jsonl"))
    watermarks = WatermarkStore(root).load("bcb_sgs")
    assert len(watermarks) == 7 and "selic_meta" not in watermarks


async def test_transparencia_skipped_without_key(
    settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests: list[httpx.Request] = []

    async def no_network(_self: object, request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=[])

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", no_network)
    # A máquina pode ter TRANSPARENCIA_API_KEY no ambiente.
    without_key = settings.model_copy(update={"transparencia_api_key": None})

    r = await run_ingestion(without_key, only={"transparencia"})

    assert r.entities == 0 and r.rows == 0
    assert requests == []


async def test_empty_batches_land_nothing_and_keep_watermarks(settings: Settings) -> None:
    root = settings.landing_root
    WatermarkStore(root).save("bcb_sgs", "selic_meta", "2024-05-01")
    empty = httpx.MockTransport(lambda _request: httpx.Response(404, json=[]))

    r = await run_ingestion(
        settings, transport=empty, only={"bcb_sgs"}, start_date=START, today=TODAY
    )

    assert (r.entities, r.rows, r.drift) == (0, 0, [])  # lote vazio não é drift
    assert list(root.rglob("*.jsonl")) == []
    assert WatermarkStore(root).load("bcb_sgs") == {"selic_meta": "2024-05-01"}


def test_runner_has_no_offline_flag() -> None:
    assert "offline" not in inspect.signature(run_ingestion).parameters


def test_source_catalog_is_read_as_utf8(
    settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Simula uma máquina cujo encoding padrão não é UTF-8 (ver test_manifest_is_utf8).
    monkeypatch.setattr(io, "text_encoding", lambda encoding, _stacklevel=2: encoding or "cp1252")

    series = load_source_catalog(settings)["bcb_sgs"]["series"]

    names = {s["slug"]: s["name"] for s in series}
    assert names["selic_diaria"] == "Taxa Selic diária"
