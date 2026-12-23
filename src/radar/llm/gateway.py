"""Gateway de LLM: cada tier é uma lista ordenada de deployments em `litellm_router.yaml`."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field

from radar.settings import Settings

if TYPE_CHECKING:
    from crewai.llms.base_llm import BaseLLM

logger = logging.getLogger(__name__)

Tier = Literal["fast", "reasoning", "code", "vision", "sql-slm"]

# Deployments sem `api_key_env` são Databricks Foundation Models: o SDK autentica, mas
# precisa saber o workspace.
DATABRICKS_HOST_ENV = "DATABRICKS_HOST"


class NoLLMAvailable(RuntimeError):
    """Nenhum deployment do tier tem credencial neste ambiente."""


class Deployment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    model: str
    api_key_env: str | None = None
    params: dict[str, Any] = Field(default_factory=dict)

    @property
    def required_env(self) -> str:
        return self.api_key_env or DATABRICKS_HOST_ENV

    @property
    def available(self) -> bool:
        return bool(os.environ.get(self.required_env))


class RouterConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tiers: dict[Tier, list[Deployment]]

    def deployments(self, tier: Tier) -> list[Deployment]:
        """Deployments do tier; `sql-slm` vazio (até a Task 40) usa os de `reasoning`."""
        found = self.tiers.get(tier, [])
        if not found and tier == "sql-slm":
            logger.warning("tier sql-slm sem deployment; usando reasoning")
            return self.deployments("reasoning")
        return found


def load_router_config(path: str | Path) -> RouterConfig:
    return RouterConfig.model_validate(yaml.safe_load(Path(path).read_text(encoding="utf-8")))


def get_llm(tier: Tier, settings: Settings) -> BaseLLM:
    """LLM do primeiro deployment com credencial; os demais com credencial são fallback."""
    deployments = load_router_config(settings.llm_router_config).deployments(tier)
    available = [d for d in deployments if d.available]
    if not available:
        missing = ", ".join(dict.fromkeys(d.required_env for d in deployments))
        raise NoLLMAvailable(
            f"nenhum LLM disponível para o tier '{tier}'; defina uma de: {missing}"
        )

    from crewai import LLM

    first, *rest = available
    fallbacks = [{"model": d.model, **d.params} for d in rest]
    return LLM(model=first.model, is_litellm=True, fallbacks=fallbacks, **first.params)
