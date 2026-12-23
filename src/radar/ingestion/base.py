"""Primitivas de ingestão: cliente HTTP resiliente, rate limit, landing idempotente e watermarks.

Princípios:
- *At-least-once* na extração + idempotência no destino (Auto CDC deduplica por chave).
- Cada execução grava um manifesto: o que foi pedido, quantos registros, hash do payload.
- Watermark por (fonte, entidade) permite cargas incrementais e reprocessamento controlado.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from tenacity import (
    AsyncRetrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential_jitter,
)

from radar.contracts.drift import DriftReport
from radar.settings import Settings


class TokenBucket:
    """Rate limiter assíncrono (token bucket). Respeita limites de API pública."""

    def __init__(self, rate_per_min: float, burst: int | None = None) -> None:
        self.capacity = burst or max(1, int(rate_per_min // 6))
        self.tokens = float(self.capacity)
        self.refill_per_s = rate_per_min / 60.0
        self.updated = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            while True:
                now = time.monotonic()
                refill = (now - self.updated) * self.refill_per_s
                self.tokens = min(self.capacity, self.tokens + refill)
                self.updated = now
                if self.tokens >= 1:
                    self.tokens -= 1
                    return
                await asyncio.sleep((1 - self.tokens) / self.refill_per_s)


def _is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, httpx.TransportError):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in {408, 425, 429, 500, 502, 503, 504}
    return False


class ResilientClient:
    """httpx.AsyncClient + retries exponenciais com jitter + concorrência limitada."""

    def __init__(
        self,
        *,
        concurrency: int = 4,
        timeout_s: float = 30.0,
        rate_per_min: float | None = None,
        headers: dict[str, str] | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        max_attempts: int = 5,
    ) -> None:
        self._client = httpx.AsyncClient(
            timeout=timeout_s,
            headers={"User-Agent": "radar-br/0.1 (+dados-publicos)", **(headers or {})},
            transport=transport,
            follow_redirects=True,
        )
        self._sem = asyncio.Semaphore(concurrency)
        self._bucket = TokenBucket(rate_per_min) if rate_per_min else None
        self._max_attempts = max_attempts

    async def get_json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(self._max_attempts),
            wait=wait_exponential_jitter(initial=1, max=30),
            retry=retry_if_exception(_is_retryable),
            reraise=True,
        ):
            with attempt:
                if self._bucket:
                    await self._bucket.acquire()
                async with self._sem:
                    resp = await self._client.get(url, params=params)
                if resp.status_code == 404:
                    return []  # SGS devolve 404 para janelas sem dado
                resp.raise_for_status()
                return resp.json()
        raise RuntimeError("unreachable")

    async def aclose(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> ResilientClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()


@dataclass(frozen=True)
class Batch:
    """Um lote de registros brutos de uma entidade, pronto para o landing."""

    source: str
    entity: str
    records: list[dict[str, Any]]
    request: dict[str, Any] = field(default_factory=dict)
    high_watermark: str | None = None


class Source(ABC):
    """Contrato de toda fonte: produzir lotes de forma incremental a partir de um watermark."""

    name: str

    @abstractmethod
    def extract(self, watermarks: dict[str, str]) -> AsyncIterator[Batch]: ...


class WatermarkStore:
    """Watermarks persistidos em JSON no landing (Volume UC em produção)."""

    def __init__(self, root: Path) -> None:
        self.path = root / "_state" / "watermarks.json"

    def load(self, source: str) -> dict[str, str]:
        if not self.path.exists():
            return {}
        return json.loads(self.path.read_text()).get(source, {})

    def save(self, source: str, entity: str, value: str) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        data = json.loads(self.path.read_text()) if self.path.exists() else {}
        data.setdefault(source, {})[entity] = value
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2, sort_keys=True))
        tmp.replace(self.path)  # rename atômico


class LandingWriter:
    """Grava JSONL particionado no estilo Hive: source=/entity=/ingest_date=/run_id.jsonl.

    O Auto Loader lê esse layout direto do Volume; cada linha carrega metadados de
    linhagem (`_run_id`, `_ingested_at`, `_request`) que viram colunas no bronze.
    """

    def __init__(self, root: Path, run_id: str | None = None) -> None:
        self.root = root
        self.run_id = run_id or f"{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
        self.manifest: list[dict[str, Any]] = []

    def _write_records(self, base: Path, batch: Batch) -> tuple[Path, str]:
        """Grava o lote sob `base` e devolve o caminho e o hash do conteúdo."""
        ingested_at = datetime.now(UTC)
        part = (
            base
            / f"source={batch.source}"
            / f"entity={batch.entity}"
            / f"ingest_date={ingested_at.date().isoformat()}"
        )
        part.mkdir(parents=True, exist_ok=True)
        lineage = {
            "_run_id": self.run_id,
            "_ingested_at": ingested_at.isoformat(),
            "_request": batch.request,
        }
        payload = "\n".join(
            json.dumps({**r, **lineage}, ensure_ascii=False, default=str) for r in batch.records
        )
        # `_ingested_at` fica fora do hash: muda a cada write e quebraria a idempotência
        content = json.dumps([batch.request, batch.records], ensure_ascii=False, default=str)
        digest = hashlib.sha256(content.encode()).hexdigest()[:16]
        path = part / f"{self.run_id}-{digest}.jsonl"
        if not path.exists():  # mesmo conteúdo => mesmo arquivo => idempotente
            path.write_text(payload + "\n", encoding="utf-8")
        return path, digest

    def write(self, batch: Batch) -> Path | None:
        if not batch.records:
            return None
        path, digest = self._write_records(self.root, batch)
        if all(entry["path"] != str(path) for entry in self.manifest):
            self.manifest.append(
                {
                    "source": batch.source,
                    "entity": batch.entity,
                    "rows": len(batch.records),
                    "sha256_16": digest,
                    "path": str(path),
                    "high_watermark": batch.high_watermark,
                }
            )
        return path

    def quarantine(self, batch: Batch, report: DriftReport) -> Path:
        """Guarda o lote em `_quarantine/`, com o relatório de drift ao lado (`.drift.json`).

        Fica fora do manifesto e do layout `source=*/` que o Auto Loader lê.
        """
        path, _ = self._write_records(self.root / "_quarantine", batch)
        path.with_suffix(".drift.json").write_text(
            report.model_dump_json(indent=2), encoding="utf-8"
        )
        return path

    def write_manifest(self) -> Path:
        path = self.root / "_manifests" / f"{self.run_id}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(self.manifest, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return path


def client_from_settings(settings: Settings, **kw: Any) -> ResilientClient:
    return ResilientClient(
        concurrency=settings.http_concurrency, timeout_s=settings.http_timeout_s, **kw
    )
