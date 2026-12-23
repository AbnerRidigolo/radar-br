"""Gateway LLM por tiers e dublê ScriptedLLM. Nenhum teste chama provedor."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import get_args

import pytest
from pydantic import BaseModel, ValidationError

import radar
from radar.llm.gateway import NoLLMAvailable, Tier, get_llm, load_router_config
from tests.fakes.llm import ScriptedLLM

CREDENTIALS = ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "DATABRICKS_HOST")


@pytest.fixture(autouse=True)
def _offline_prices(monkeypatch):
    """Tabela de preços embutida no pacote: sem isto o LiteLLM a baixa ao ser importado."""
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")


@pytest.fixture
def no_credentials(monkeypatch):
    for v in CREDENTIALS:
        monkeypatch.delenv(v, raising=False)


def test_raises_when_no_deployment_available(settings, monkeypatch):
    for v in ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "DATABRICKS_HOST"):
        monkeypatch.delenv(v, raising=False)
    with pytest.raises(NoLLMAvailable, match="ANTHROPIC_API_KEY") as exc:
        get_llm("fast", settings)
    assert all(v in str(exc.value) for v in CREDENTIALS)


def test_picks_first_deployment_with_key(settings, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "x")
    assert get_llm("reasoning", settings).model.startswith("anthropic/")


def test_skips_deployment_without_key(settings, no_credentials, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "x")
    assert get_llm("fast", settings).model.startswith("openai/")


def test_databricks_needs_only_the_host(settings, no_credentials, monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "https://example.invalid")
    assert get_llm("fast", settings).model.startswith("databricks/")


def test_fallbacks_are_the_other_available_deployments(settings, no_credentials, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "x")
    monkeypatch.setenv("DATABRICKS_HOST", "https://example.invalid")
    llm = get_llm("reasoning", settings)
    providers = [f["model"].split("/")[0] for f in llm.additional_params["fallbacks"]]
    assert providers == ["databricks"]  # OpenAI fica de fora: sem chave


def test_deployment_params_reach_llm_and_fallbacks(settings, no_credentials, monkeypatch, tmp_path):
    path = tmp_path / "router.yaml"
    path.write_text(
        "tiers:\n"
        "  fast:\n"
        "    - {model: anthropic/a, api_key_env: ANTHROPIC_API_KEY, params: {max_tokens: 11}}\n"
        "    - {model: databricks/b, params: {max_tokens: 22}}\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("ANTHROPIC_API_KEY", "x")
    monkeypatch.setenv("DATABRICKS_HOST", "https://example.invalid")
    llm = get_llm("fast", settings.model_copy(update={"llm_router_config": path}))
    assert llm.max_tokens == 11
    assert llm.additional_params["fallbacks"] == [{"model": "databricks/b", "max_tokens": 22}]


def test_every_tier_ends_with_databricks_foundation_model(settings):
    config = load_router_config(settings.llm_router_config)
    assert set(config.tiers) == set(get_args(Tier))
    for tier in get_args(Tier):
        assert config.deployments(tier)[-1].model.startswith("databricks/"), tier


def test_sql_slm_falls_back_to_reasoning_and_logs(settings, no_credentials, monkeypatch, caplog):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "x")
    config = load_router_config(settings.llm_router_config)
    assert config.tiers["sql-slm"] == []
    with caplog.at_level(logging.WARNING, logger="radar.llm.gateway"):
        assert get_llm("sql-slm", settings).model == get_llm("reasoning", settings).model
    assert "sql-slm" in caplog.text


def test_router_config_rejects_unknown_tier(tmp_path):
    path = tmp_path / "router.yaml"
    path.write_text("tiers: {turbo: []}\n", encoding="utf-8")
    with pytest.raises(ValidationError):
        load_router_config(path)


def test_gateway_never_imports_test_fakes():
    sources = list(Path(radar.__file__).parent.rglob("*.py"))
    assert any(p.name == "gateway.py" for p in sources)
    for path in sources:
        text = path.read_text(encoding="utf-8")
        assert "tests.fakes" not in text and "ScriptedLLM" not in text, path


class Answer(BaseModel):
    valor: float
    fonte: str


def test_scripted_llm_drives_a_crew():
    from crewai import Agent, Crew, Task

    llm = ScriptedLLM(responses=['{"valor": 4.26, "fonte": "BCB"}'])
    agent = Agent(role="Analista", goal="Responder", backstory="Economista", llm=llm)
    task = Task(
        description="Informe o IPCA de 2025",
        expected_output="JSON com valor e fonte",
        agent=agent,
        output_pydantic=Answer,
    )
    result = Crew(agents=[agent], tasks=[task]).kickoff()
    assert result.pydantic == Answer(valor=4.26, fonte="BCB")
    assert "Informe o IPCA de 2025" in str(llm.calls[0])


def test_scripted_match_by_prompt_substring():
    llm = ScriptedLLM(responses=["padrão"], match={"IPCA": "4,26%"})
    assert llm.call("Qual o IPCA?") == "Thought: resposta roteirizada\nFinal Answer: 4,26%"
    assert llm.call([{"role": "user", "content": "Oi"}]).endswith("Final Answer: padrão")
    assert llm.calls == [
        [{"role": "user", "content": "Qual o IPCA?"}],
        [{"role": "user", "content": "Oi"}],
    ]


def test_scripted_callable_receives_messages():
    llm = ScriptedLLM(responses=lambda messages: messages[-1]["content"].upper())
    assert llm.call("oi").endswith("Final Answer: OI")


def test_scripted_llm_fails_loudly_when_script_runs_out():
    llm = ScriptedLLM(responses=["única"])
    llm.call("a")
    with pytest.raises(AssertionError, match="roteiro"):
        llm.call("b")
