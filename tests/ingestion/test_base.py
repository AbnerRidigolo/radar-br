"""Caracterização das primitivas de ingestão: cliente HTTP, rate limit, landing e watermarks."""

from __future__ import annotations

import asyncio
import io
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from radar.ingestion import base
from radar.ingestion.base import Batch, LandingWriter, ResilientClient, TokenBucket, WatermarkStore

URL = "https://api.exemplo.gov.br/dados"


@pytest.fixture
def no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """Zera a espera entre tentativas; o backoff real levaria segundos."""

    async def instant(_delay: float) -> None:
        return None

    monkeypatch.setattr(asyncio, "sleep", instant)


def _scripted_transport(*statuses: int) -> tuple[httpx.MockTransport, list[httpx.Request]]:
    """Responde um status por chamada, na ordem, e guarda as requisições recebidas."""
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(statuses[len(calls) - 1], json={"ok": True})

    return httpx.MockTransport(handler), calls


def _ticking_datetime() -> Callable[[tzinfo | None], datetime]:
    """Relógio que avança um segundo a cada leitura."""
    current = datetime(2024, 5, 1, 12, 0, tzinfo=UTC)

    def now(_tz: tzinfo | None = None) -> datetime:
        nonlocal current
        current += timedelta(seconds=1)
        return current

    return now


async def test_retries_on_503_then_succeeds(no_backoff: None) -> None:
    transport, calls = _scripted_transport(503, 503, 200)
    async with ResilientClient(transport=transport) as client:
        assert await client.get_json(URL) == {"ok": True}
    assert len(calls) == 3


async def test_does_not_retry_on_400(no_backoff: None) -> None:
    transport, calls = _scripted_transport(400)
    async with ResilientClient(transport=transport) as client:
        with pytest.raises(httpx.HTTPStatusError):
            await client.get_json(URL)
    assert len(calls) == 1


async def test_404_returns_empty_list() -> None:
    transport, calls = _scripted_transport(404)
    async with ResilientClient(transport=transport) as client:
        assert await client.get_json(URL) == []
    assert len(calls) == 1


async def test_token_bucket_limits_rate(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = 0.0

    async def sleep(delay: float) -> None:
        nonlocal clock
        clock += delay

    # Troca os nomes só dentro de base.py: o event loop também usa time.monotonic.
    monkeypatch.setattr(base, "time", SimpleNamespace(monotonic=lambda: clock))
    monkeypatch.setattr(base, "asyncio", SimpleNamespace(Lock=asyncio.Lock, sleep=sleep))

    bucket = TokenBucket(120, burst=1)
    for _ in range(3):
        await bucket.acquire()

    assert clock == pytest.approx(1.0)


def test_landing_path_is_hive_partitioned(tmp_path: Path) -> None:
    p = LandingWriter(tmp_path, run_id="r1").write(Batch("bcb_sgs", "selic_meta", [{"a": 1}]))
    assert p is not None
    assert p.parent.name.startswith("ingest_date=")
    assert "source=bcb_sgs/entity=selic_meta" in p.as_posix()


def test_same_content_same_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # O relógio avança entre os writes: a hora da ingestão não faz parte do conteúdo.
    monkeypatch.setattr(base, "datetime", SimpleNamespace(now=_ticking_datetime()))
    writer = LandingWriter(tmp_path, run_id="r1")
    batch = Batch("bcb_sgs", "selic_meta", [{"a": 1}], request={"serie": 432})

    first = writer.write(batch)
    second = writer.write(batch)

    assert first == second
    assert len(list(tmp_path.rglob("*.jsonl"))) == 1


def test_rows_carry_lineage(tmp_path: Path) -> None:
    request = {"serie": 432}
    batch = Batch("bcb_sgs", "selic_meta", [{"a": 1}, {"a": 2}], request=request)
    p = LandingWriter(tmp_path, run_id="r1").write(batch)
    assert p is not None

    rows = [json.loads(line) for line in p.read_text(encoding="utf-8").splitlines()]

    assert [r["a"] for r in rows] == [1, 2]
    for row in rows:
        assert row["_run_id"] == "r1"
        assert datetime.fromisoformat(row["_ingested_at"]).tzinfo is not None
        assert row["_request"] == request


def test_repeated_write_does_not_duplicate_manifest_entry(tmp_path: Path) -> None:
    writer = LandingWriter(tmp_path, run_id="r1")
    batch = Batch("bcb_sgs", "selic_meta", [{"a": 1}])

    writer.write(batch)
    writer.write(batch)

    assert len(writer.manifest) == 1


def test_manifest_is_utf8(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Simula uma máquina cujo encoding padrão não é UTF-8. O pathlib resolve o padrão por
    # io.text_encoding; no Python 3.11 ele não consulta locale.getpreferredencoding.
    monkeypatch.setattr(io, "text_encoding", lambda encoding, _stacklevel=2: encoding or "cp1252")
    writer = LandingWriter(tmp_path, run_id="r1")
    # O manifesto guarda metadados do lote, não os registros.
    writer.write(Batch("ibge", "municipios", [{"nome": "São Paulo"}], high_watermark="São Paulo"))

    text = writer.write_manifest().read_bytes().decode("utf-8")

    assert "São Paulo" in text


def test_ingest_date_uses_utc_like_ingested_at(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 23:30 em Brasília já é o dia seguinte em UTC.
    frozen = datetime(2024, 5, 1, 23, 30, tzinfo=timezone(timedelta(hours=-3)))
    clock = SimpleNamespace(now=lambda tz=None: frozen.astimezone(tz) if tz else frozen)
    monkeypatch.setattr(base, "datetime", clock)

    p = LandingWriter(tmp_path, run_id="r1").write(Batch("bcb_sgs", "selic_meta", [{"a": 1}]))
    assert p is not None

    row = json.loads(p.read_text(encoding="utf-8"))
    assert p.parent.name == "ingest_date=2024-05-02"
    assert datetime.fromisoformat(row["_ingested_at"]).date().isoformat() == "2024-05-02"


def test_empty_batch_writes_nothing_and_keeps_watermark(tmp_path: Path) -> None:
    wm = WatermarkStore(tmp_path)
    wm.save("bcb_sgs", "selic_meta", "2024-05-01")
    assert LandingWriter(tmp_path).write(Batch("bcb_sgs", "selic_meta", [])) is None
    assert list(tmp_path.rglob("*.jsonl")) == []
    assert wm.load("bcb_sgs") == {"selic_meta": "2024-05-01"}


def test_watermark_save_is_atomic(tmp_path: Path) -> None:
    wm = WatermarkStore(tmp_path)
    wm.save("bcb_sgs", "selic_meta", "2024-05-01")
    wm.save("bcb_sgs", "selic_meta", "2024-06-01")
    assert [p.name for p in wm.path.parent.iterdir()] == ["watermarks.json"]
    assert wm.load("bcb_sgs") == {"selic_meta": "2024-06-01"}
