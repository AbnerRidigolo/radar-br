"""Custo de LLM por execução: soma tokens × preço e corta quando passa do orçamento."""

from __future__ import annotations

import logging
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

logger = logging.getLogger(__name__)


class BudgetExceeded(Exception):
    """A execução gastou mais do que o orçamento de LLM permite."""


class CostTracker:
    """Acumula o custo em US$ das chamadas de LLM de uma execução."""

    def __init__(self, budget_usd: float) -> None:
        self.budget_usd = budget_usd
        self._total_usd = 0.0
        self._lock = threading.Lock()  # o LiteLLM chama o callback de outra thread

    @property
    def total_usd(self) -> float:
        return self._total_usd

    def add(self, model: str, prompt_tokens: int, completion_tokens: int) -> None:
        """Soma uma chamada; levanta `BudgetExceeded` se o total passar do orçamento."""
        cost = _price(model, prompt_tokens, completion_tokens)
        with self._lock:
            self._total_usd += cost
        self._check()

    def _check(self) -> None:
        if self.total_usd > self.budget_usd:
            raise BudgetExceeded(
                f"custo de LLM US$ {self.total_usd:.4f} passou do orçamento "
                f"de US$ {self.budget_usd:.4f}"
            )

    def as_litellm_callback(self) -> Any:
        """`CustomLogger` que soma aqui cada chamada bem-sucedida.

        O LiteLLM engole exceções de callback: o estouro só chega a quem chama na próxima
        `add` direta ou na saída de `tracking`.
        """
        from litellm.integrations.custom_logger import CustomLogger

        tracker = self

        class _CostCallback(CustomLogger):
            def log_success_event(
                self, kwargs: Any, response_obj: Any, start_time: Any, end_time: Any
            ) -> None:
                tracker._add_response(kwargs, response_obj)

            async def async_log_success_event(
                self, kwargs: Any, response_obj: Any, start_time: Any, end_time: Any
            ) -> None:
                tracker._add_response(kwargs, response_obj)

        return _CostCallback()

    def _add_response(self, kwargs: dict[str, Any], response: Any) -> None:
        # Callbacks do LiteLLM são globais; o contexto diz de qual execução é a chamada.
        if _current.get() not in (None, self):
            return
        usage = getattr(response, "usage", None)
        if usage is None:
            return
        model, provider = kwargs["model"], kwargs.get("custom_llm_provider")
        if provider and not model.startswith(f"{provider}/"):
            model = f"{provider}/{model}"
        try:
            self.add(model, usage.prompt_tokens or 0, usage.completion_tokens or 0)
        except BudgetExceeded as exc:
            logger.warning("%s", exc)


_current: ContextVar[CostTracker | None] = ContextVar("radar_cost_tracker", default=None)


@contextmanager
def tracking(budget: float) -> Iterator[CostTracker]:
    """Mede as chamadas de LLM feitas no bloco; levanta `BudgetExceeded` se estourarem."""
    import litellm

    tracker = CostTracker(budget)
    callback = tracker.as_litellm_callback()
    registries: tuple[list[Any], ...] = (litellm.success_callback, litellm._async_success_callback)
    for registry in registries:
        registry.append(callback)
    token = _current.set(tracker)
    try:
        yield tracker
        tracker._check()
    finally:
        _current.reset(token)
        for registry in registries:
            if callback in registry:
                registry.remove(callback)


def _price(model: str, prompt_tokens: int, completion_tokens: int) -> float:
    import litellm

    try:
        prompt_usd, completion_usd = litellm.cost_per_token(
            model=model, prompt_tokens=prompt_tokens, completion_tokens=completion_tokens
        )
    except Exception as exc:  # o LiteLLM usa tipos diferentes para "modelo sem preço"
        logger.warning("modelo sem preço no LiteLLM, custo contado como 0: %s (%s)", model, exc)
        return 0.0
    return prompt_usd + completion_usd


def count_tokens(model: str, messages: list[dict[str, Any]]) -> int:
    """Tokens de entrada que `messages` ocupa em `model` (estimativa local, sem rede)."""
    import litellm

    return int(litellm.token_counter(model=model, messages=messages))
