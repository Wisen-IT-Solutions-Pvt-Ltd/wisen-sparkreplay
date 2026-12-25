"""Anthropic Claude provider (``[ai]`` extra: the official ``anthropic`` SDK).

Defaults: model ``claude-opus-5-5`` (adaptive thinking is always on for this model; depth is
set with ``effort``), server-side refusal fallbacks enabled (``fallbacks="default"`` with
the ``server-side-fallback-2026-07-01`` beta) - pass ``fallbacks=False`` to turn them off.
Credentials resolve the SDK's usual way (``ANTHROPIC_API_KEY``, ``ANTHROPIC_AUTH_TOKEN`` or
an ``ant auth login`` profile) unless ``api_key_env`` names another variable. The SDK
retries transient errors itself (``max_retries``).
"""

from __future__ import annotations

import os
from typing import Any

from ..exceptions import AIProviderError, OptionalDependencyError
from .base import AIRequest, AIResponse

DEFAULT_MODEL = "claude-opus-5-5"
FALLBACK_BETA = "server-side-fallback-2026-07-01"


class AnthropicProvider:
    name = "anthropic"

    def __init__(
        self,
        model: str | None = None,
        *,
        api_key_env: str | None = None,
        max_retries: int = 3,
        timeout_s: float = 60.0,
        effort: str = "medium",
        fallbacks: bool = True,
        client: Any = None,
    ) -> None:
        self.model = model or DEFAULT_MODEL
        self.effort = effort
        self.fallbacks = fallbacks
        if client is not None:
            self.client = client
            return
        try:
            import anthropic
        except ImportError as exc:
            raise OptionalDependencyError("The Anthropic AI provider", "ai", "anthropic") from exc
        kwargs: dict[str, Any] = {"max_retries": max_retries, "timeout": timeout_s}
        if api_key_env:
            key = os.environ.get(api_key_env)
            if not key:
                raise AIProviderError(f"environment variable {api_key_env} is not set")
            kwargs["api_key"] = key
        self.client = anthropic.Anthropic(**kwargs)

    def complete(self, request: AIRequest) -> AIResponse:
        import anthropic

        params: dict[str, Any] = {
            "model": self.model,
            "max_tokens": request.max_output_tokens,
            "system": request.system,
            "messages": [{"role": "user", "content": request.user}],
            "output_config": {"effort": self.effort},
        }
        try:
            if self.fallbacks:
                response = self.client.beta.messages.create(betas=[FALLBACK_BETA], fallbacks="default", **params)
            else:
                response = self.client.messages.create(**params)
        except anthropic.AuthenticationError as exc:
            raise AIProviderError(
                "Anthropic authentication failed: run `ant auth login` or set ANTHROPIC_API_KEY"
            ) from exc
        except anthropic.RateLimitError as exc:
            raise AIProviderError("Anthropic rate limit reached after retries; try again later") from exc
        except anthropic.APIStatusError as exc:
            raise AIProviderError(f"Anthropic API error {exc.status_code}: {exc.message}") from exc
        except anthropic.APIConnectionError as exc:
            raise AIProviderError(f"cannot reach the Anthropic API: {exc}") from exc
        notes: list[str] = []
        if response.stop_reason == "refusal":
            details = getattr(response, "stop_details", None)
            category = getattr(details, "category", None) if details else None
            raise AIProviderError(f"the model declined the request (refusal{', ' + str(category) if category else ''})")
        if response.stop_reason == "max_tokens":
            notes.append("output reached max_output_tokens and may be cut off")
        text = "".join(block.text for block in response.content if block.type == "text")
        usage = getattr(response, "usage", None)
        return AIResponse(
            text=text,
            provider=self.name,
            model=str(getattr(response, "model", self.model)),
            input_tokens=getattr(usage, "input_tokens", None),
            output_tokens=getattr(usage, "output_tokens", None),
            stop_reason=response.stop_reason,
            notes=notes,
        )
