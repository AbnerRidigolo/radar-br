"""LLM determinístico para testes de unidade: responde por roteiro e grava o que recebeu."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from crewai.llms.base_llm import BaseLLM
from pydantic import Field

Messages = list[dict[str, Any]]


class ScriptedLLM(BaseLLM):
    """`match` (substring do prompt → resposta) tem prioridade; o resto sai de `responses`.

    `responses` é uma fila (acabou, falha) ou uma função das mensagens. A resposta sai no
    formato ReAct que o executor do CrewAI interpreta.
    """

    model: str = "scripted"
    responses: list[str] | Callable[[Messages], str] = Field(default_factory=list)
    match: dict[str, str] = Field(default_factory=dict)
    calls: list[Messages] = Field(default_factory=list)

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**{"model": "scripted", **kwargs})

    def call(self, messages: str | Messages, *args: Any, **kwargs: Any) -> str:
        if isinstance(messages, str):
            messages = [{"role": "user", "content": messages}]
        self.calls.append([dict(m) for m in messages])
        return f"Thought: resposta roteirizada\nFinal Answer: {self._answer(messages)}"

    async def acall(self, messages: str | Messages, *args: Any, **kwargs: Any) -> str:
        return self.call(messages, *args, **kwargs)

    def supports_function_calling(self) -> bool:
        return False

    def _answer(self, messages: Messages) -> str:
        prompt = "\n".join(str(m.get("content", "")) for m in messages)
        for needle, response in self.match.items():
            if needle in prompt:
                return response
        if callable(self.responses):
            return self.responses(messages)
        if not self.responses:
            raise AssertionError(f"ScriptedLLM: roteiro esgotado na chamada {len(self.calls)}")
        return self.responses.pop(0)
