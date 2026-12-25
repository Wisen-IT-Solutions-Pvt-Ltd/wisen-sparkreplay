"""OpenAI and OpenAI-compatible providers (``[ai]`` extra: the ``openai`` SDK).

The model must be named explicitly (no default is assumed). ``OpenAIProvider`` uses the
Responses API; ``OpenAICompatibleProvider`` uses Chat Completions against ``base_url``
(vLLM, Ollama, LiteLLM and similar servers).
"""

from __future__ import annotations

import os
from typing import Any

from ..exceptions import AIProviderError, ConfigurationError, OptionalDependencyError
from .base import AIRequest, AIResponse


def _client(api_key_env: str | None, base_url: str | None, max_retries: int, timeout_s: float) -> Any:
    try:
        import openai
    except ImportError as exc:
        raise OptionalDependencyError("The OpenAI AI provider", "ai", "openai") from exc
    kwargs: dict[str, Any] = {"max_retries": max_retries, "timeout": timeout_s}
    if api_key_env:
        key = os.environ.get(api_key_env)
        if not key:
            raise AIProviderError(f"environment variable {api_key_env} is not set")
        kwargs["api_key"] = key
    if base_url:
        kwargs["base_url"] = base_url
    return openai.OpenAI(**kwargs)


class OpenAIProvider:
    name = "openai"

    def __init__(
        self,
        model: str | None,
        *,
        api_key_env: str | None = None,
        base_url: str | None = None,
        max_retries: int = 3,
        timeout_s: float = 60.0,
        client: Any = None,
    ) -> None:
        if not model:
            raise ConfigurationError("set ai.model to the OpenAI model to use")
        self.model = model
        self.client = client or _client(api_key_env, base_url, max_retries, timeout_s)

    def complete(self, request: AIRequest) -> AIResponse:
        try:
            response = self.client.responses.create(
                model=self.model,
                instructions=request.system,
                input=request.user,
                max_output_tokens=request.max_output_tokens,
            )
        except Exception as exc:
            raise AIProviderError(f"OpenAI request failed: {type(exc).__name__}: {exc}") from exc
        usage = getattr(response, "usage", None)
        return AIResponse(
            text=str(response.output_text),
            provider=self.name,
            model=self.model,
            input_tokens=getattr(usage, "input_tokens", None),
            output_tokens=getattr(usage, "output_tokens", None),
            stop_reason=getattr(response, "status", None),
        )


class OpenAICompatibleProvider:
    name = "openai-compatible"

    def __init__(
        self,
        model: str | None,
        *,
        base_url: str | None,
        api_key_env: str | None = None,
        max_retries: int = 3,
        timeout_s: float = 60.0,
        client: Any = None,
    ) -> None:
        if not model or not base_url:
            raise ConfigurationError("openai-compatible providers need ai.model and ai.base_url")
        self.model = model
        self.client = client or _client(api_key_env, base_url, max_retries, timeout_s)

    def complete(self, request: AIRequest) -> AIResponse:
        try:
            response = self.client.chat.completions.create(
                model=self.model,
                max_tokens=request.max_output_tokens,
                messages=[{"role": "system", "content": request.system}, {"role": "user", "content": request.user}],
            )
        except Exception as exc:
            raise AIProviderError(f"request to the OpenAI-compatible endpoint failed: {exc}") from exc
        choice = response.choices[0]
        usage = getattr(response, "usage", None)
        return AIResponse(
            text=str(choice.message.content or ""),
            provider=self.name,
            model=self.model,
            input_tokens=getattr(usage, "prompt_tokens", None),
            output_tokens=getattr(usage, "completion_tokens", None),
            stop_reason=choice.finish_reason,
        )
