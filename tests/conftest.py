"""Fixtures compartilhadas dos testes de unidade (sem rede)."""

from __future__ import annotations

from pathlib import Path

import pytest

from radar.settings import Settings, get_settings


@pytest.fixture(autouse=True)
def _no_telemetry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Desliga telemetria de CrewAI, OpenTelemetry e MLflow em todo teste."""
    monkeypatch.setenv("CREWAI_DISABLE_TELEMETRY", "true")
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    monkeypatch.setenv("MLFLOW_DISABLE_AGENT_HINT", "1")


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    """Settings isolado: landing num diretório temporário, sem ler `.env`."""
    get_settings.cache_clear()
    return Settings(_env_file=None, landing_volume=str(tmp_path / "landing"))
