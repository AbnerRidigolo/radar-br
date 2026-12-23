"""Orçamento de LLM: preço por token, limite por execução e callback do LiteLLM."""

from __future__ import annotations

import logging
import time

import pytest

from radar.llm.cost import BudgetExceeded, CostTracker, count_tokens, tracking

SONNET = "anthropic/claude-sonnet-5-5"
MESSAGES = [{"role": "user", "content": "Qual foi o IPCA de 2025?"}]


@pytest.fixture(autouse=True)
def _offline_prices(monkeypatch):
    """Tabela de preços embutida no pacote: sem isto o LiteLLM a baixa ao ser importado."""
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")


def _complete(**kwargs):
    """Passa pelo LiteLLM de verdade; `mock_response` corta a chamada ao provedor."""
    import litellm

    return litellm.completion(
        model=SONNET, messages=MESSAGES, api_key="x", mock_response="4,26%", **kwargs
    )


def _wait_for_cost(tracker: CostTracker, timeout_s: float = 5.0) -> float:
    """O LiteLLM chama o callback de sucesso em outra thread."""
    deadline = time.monotonic() + timeout_s
    while tracker.total_usd == 0 and time.monotonic() < deadline:
        time.sleep(0.01)
    return tracker.total_usd


def test_budget_exceeded_raises():
    with pytest.raises(BudgetExceeded), tracking(0.01) as t:
        t.add("anthropic/claude-sonnet-5-5", 10_000, 10_000)


def test_total_accumulates_litellm_prices():
    import litellm

    tracker = CostTracker(budget_usd=10)
    tracker.add(SONNET, 1_000, 500)
    tracker.add(SONNET, 1_000, 500)
    once = sum(litellm.cost_per_token(model=SONNET, prompt_tokens=1_000, completion_tokens=500))
    assert once > 0
    assert tracker.total_usd == pytest.approx(2 * once)


def test_unknown_model_costs_zero_and_warns(caplog):
    tracker = CostTracker(budget_usd=0.01)
    with caplog.at_level(logging.WARNING, logger="radar.llm.cost"):
        tracker.add("inexistente/modelo", 1_000_000, 1_000_000)
    assert tracker.total_usd == 0
    assert "inexistente/modelo" in caplog.text


def test_tracking_counts_litellm_calls():
    with tracking(10) as tracker:
        _complete()
        assert _wait_for_cost(tracker) > 0


def test_tracking_counts_async_litellm_calls():
    import asyncio

    import litellm

    async def run() -> float:
        with tracking(10) as tracker:
            await litellm.acompletion(
                model=SONNET, messages=MESSAGES, api_key="x", mock_response="4,26%"
            )
            await asyncio.to_thread(_wait_for_cost, tracker)
            await asyncio.sleep(0.1)  # uma segunda contagem indevida apareceria aqui
            return tracker.total_usd

    prompt, completion = litellm.cost_per_token(
        model=SONNET, prompt_tokens=10, completion_tokens=20
    )  # uso fixo que `mock_response` informa
    assert asyncio.run(run()) == pytest.approx(prompt + completion)


def test_tracking_raises_on_exit_when_litellm_calls_blow_the_budget():
    """O LiteLLM engole exceções de callback; o estouro tem que aparecer na saída do bloco."""
    with pytest.raises(BudgetExceeded), tracking(1e-9) as tracker:
        _complete()
        _wait_for_cost(tracker)


def test_concurrent_trackers_do_not_share_costs():
    import contextvars

    with tracking(10) as outer:
        inner_ctx = contextvars.Context()

        def other_run() -> float:
            with tracking(10) as inner:
                _complete()
                return _wait_for_cost(inner)

        assert inner_ctx.run(other_run) > 0
        assert outer.total_usd == 0


def test_tracking_unregisters_its_callback():
    import litellm

    before = (list(litellm.success_callback), list(litellm._async_success_callback))
    with tracking(10):
        pass
    assert (litellm.success_callback, litellm._async_success_callback) == before


def test_count_tokens():
    short = count_tokens(SONNET, MESSAGES)
    assert 0 < short < count_tokens(SONNET, [{"role": "user", "content": "IPCA mensal " * 50}])
