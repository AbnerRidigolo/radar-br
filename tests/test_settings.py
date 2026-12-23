"""Caracterização de radar.settings: sem modo local, nomes sempre com catálogo."""

from __future__ import annotations

from radar.settings import Settings


def test_fq_always_uses_catalog(settings):
    assert settings.fq("gold", "indicadores_mensais") == "radar.gold.indicadores_mensais"


def test_landing_root_is_volume(settings, tmp_path):
    assert settings.landing_root == tmp_path / "landing"


def test_default_landing_is_uc_volume():
    assert Settings().landing_root.as_posix() == "/Volumes/radar/landing/raw"


def test_no_local_mode_settings():
    assert not {"mode", "local_data_dir", "duckdb_path", "llm_offline"} & set(Settings.model_fields)


def test_env_prefix(monkeypatch):
    monkeypatch.setenv("RADAR_SQL_ROW_LIMIT", "42")
    assert Settings().sql_row_limit == 42
