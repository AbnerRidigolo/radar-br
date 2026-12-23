"""Fixtures dos testes de nuvem (`@pytest.mark.cloud`), que rodam no workspace `dev`.

Pulam com mensagem clara se o perfil `radar-dev` da Databricks CLI não existir.
"""

from __future__ import annotations

import configparser
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

DEV_PROFILE = "radar-dev"


def _has_profile(name: str) -> bool:
    cfg_path = Path(os.environ.get("DATABRICKS_CONFIG_FILE", Path.home() / ".databrickscfg"))
    if not cfg_path.exists():
        return False
    parser = configparser.ConfigParser()
    parser.read(cfg_path, encoding="utf-8")
    return parser.has_section(name)


@pytest.fixture(scope="session")
def dev_workspace() -> Any:
    """`WorkspaceClient` autenticado no workspace `dev` (perfil `radar-dev`)."""
    if not _has_profile(DEV_PROFILE):
        pytest.skip(f"perfil '{DEV_PROFILE}' da Databricks CLI não encontrado em ~/.databrickscfg")
    sdk = pytest.importorskip("databricks.sdk", reason="instale o extra [databricks]")
    return sdk.WorkspaceClient(profile=DEV_PROFILE)


@pytest.fixture(scope="session")
def dev_warehouse(dev_workspace: Any) -> Any:
    """`DatabricksWarehouse` apontando para o SQL warehouse do `dev`."""
    module = pytest.importorskip(
        "radar.warehouse.databricks_wh", reason="DatabricksWarehouse ainda não existe (Task 14)"
    )
    from radar.settings import get_settings

    return module.DatabricksWarehouse(get_settings())


@pytest.fixture(scope="session")
def run_job() -> Callable[[Any, str], Any]:
    """Roda um job do bundle pelo `job_key` e espera terminar: `run_job(ws, job_key) -> Run`."""

    def _run(ws: Any, job_key: str) -> Any:
        matches = [j for j in ws.jobs.list() if (j.settings.name or "").endswith(job_key)]
        if not matches:
            pytest.fail(f"job '{job_key}' não encontrado no workspace; rode o deploy do bundle")
        return ws.jobs.run_now(job_id=matches[0].job_id).result()

    return _run
