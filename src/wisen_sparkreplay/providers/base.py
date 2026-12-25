"""Provider-independent interface for the optional AI assistant."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable


@dataclass
class AIRequest:
    system: str
    user: str
    max_output_tokens: int = 2000
    timeout_s: float = 60.0


@dataclass
class AIResponse:
    text: str
    provider: str
    model: str
    input_tokens: int | None = None
    output_tokens: int | None = None
    stop_reason: str | None = None
    notes: list[str] = field(default_factory=list)


@runtime_checkable
class AIProvider(Protocol):
    name: str
    model: str

    def complete(self, request: AIRequest) -> AIResponse: ...


class EchoProvider:
    """Offline provider for tests and dry runs: returns a canned JSON answer, sends nothing."""

    name = "echo"

    def __init__(self, model: str = "echo", answer: str | None = None) -> None:
        self.model = model
        self.answer = answer
        self.requests: list[AIRequest] = []

    def complete(self, request: AIRequest) -> AIResponse:
        self.requests.append(request)
        text = self.answer or (
            '{"summary": "Echo provider: no model was called.", "key_points": [], "caveats": ["offline echo provider"]}'
        )
        return AIResponse(text=text, provider=self.name, model=self.model, stop_reason="end_turn")
