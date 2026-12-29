"""
The one place the platform talks to a language model.

Which model a deployment uses is the customer's choice, so nothing outside this module may name a
vendor or use a vendor's package.  Callers ask for a JSON reply that follows a schema and get the
same :class:`ModelReply` whichever model answered.

Settings (all environment variables):

* ``AI_PROVIDER`` - ``openai-compatible`` or ``claude``.  Unset means no AI: nothing is ever sent.
* ``AI_MODEL`` - the model's name, as its provider spells it.
* ``AI_BASE_URL`` - for ``openai-compatible``, the API's address.  OpenAI, Gemini, and the servers
  commonly used to host open-source models (vLLM, Ollama) all offer this kind of API.
* ``AI_API_KEY`` - the key, if the provider needs one.

A schema sent to a provider is a request, not a guarantee: callers must check the reply themselves.
"""

import logging
import os
from dataclasses import dataclass
from typing import Any, Protocol

import httpx

__all__ = (
    "ClaudeModel",
    "LanguageModel",
    "ModelReply",
    "ModelUnavailableError",
    "OpenAICompatibleModel",
    "configured_model",
)

logger = logging.getLogger(__name__)

_TIMEOUT_SECONDS = 120.0


class ModelUnavailableError(RuntimeError):
    """No model is set up, or the request failed (key, billing, network, rejected), so there is no reply."""


@dataclass(frozen=True, kw_only=True)
class ModelReply:
    """What a model answered.

    :param text: The reply, which should be JSON.
    :param problem: Why the reply must not be used, such as a refusal; empty if it is complete.
    """

    text: str = ""
    problem: str = ""
    input_tokens: int = 0
    output_tokens: int = 0


class LanguageModel(Protocol):
    """A model that can answer in JSON."""

    @property
    def name(self) -> str:
        """The provider and model, for logs and records."""

    def complete_json(self, system: str, prompt: str, schema: dict[str, Any]) -> ModelReply:
        """Ask for one JSON reply that follows ``schema``.

        :raises ModelUnavailableError: If the request fails.
        """


def _unavailable(exc: Exception, detail: str = "") -> ModelUnavailableError:
    logger.error("AI model request failed: %s %s", exc, detail)
    return ModelUnavailableError(f"The AI model is unavailable: {type(exc).__name__}")


class OpenAICompatibleModel:
    """Any model behind an OpenAI-style ``/chat/completions`` endpoint.

    No length limit is sent, because these servers do not agree on the parameter's name.
    """

    def __init__(self, model: str, base_url: str, api_key: str = "", transport: httpx.BaseTransport | None = None):
        self._model = model
        self._url = f"{base_url.rstrip('/')}/chat/completions"
        self._headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self._transport = transport

    @property
    def name(self) -> str:
        return f"{self._url} {self._model}"

    def complete_json(self, system: str, prompt: str, schema: dict[str, Any]) -> ModelReply:
        body = {
            "model": self._model,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": prompt}],
            "response_format": {
                "type": "json_schema",
                "json_schema": {"name": "reply", "strict": True, "schema": schema},
            },
        }
        try:
            with httpx.Client(timeout=_TIMEOUT_SECONDS, transport=self._transport) as client:
                response = client.post(self._url, json=body, headers=self._headers)
        except httpx.HTTPError as exc:
            raise _unavailable(exc) from exc
        try:
            response.raise_for_status()
            data = response.json()
            choice = data["choices"][0]
            message = choice["message"]
        except (httpx.HTTPStatusError, ValueError, KeyError, IndexError, TypeError) as exc:
            raise _unavailable(exc, response.text[:300]) from exc

        problem = ""
        if message.get("refusal") or choice.get("finish_reason") == "content_filter":
            problem = "The model declined to answer"
        elif choice.get("finish_reason") == "length":
            problem = "The model's reply was cut off before it finished"
        usage = data.get("usage") or {}
        return ModelReply(
            text=message.get("content") or "",
            problem=problem,
            input_tokens=int(usage.get("prompt_tokens") or 0),
            output_tokens=int(usage.get("completion_tokens") or 0),
        )


class ClaudeModel:
    """Claude, through Anthropic's own package (the ``claude`` extra)."""

    def __init__(self, model: str, api_key: str = "", client: Any = None):
        self._model = model
        if client is None:
            try:
                import anthropic
            except ImportError as exc:
                raise ModelUnavailableError(
                    "AI_PROVIDER is claude, which needs an extra package: uv pip install -e '.[claude]'"
                ) from exc
            # With no key given, the package looks for its own sign-in
            client = anthropic.Anthropic(api_key=api_key) if api_key else anthropic.Anthropic()
        self._client = client

    @property
    def name(self) -> str:
        return f"claude {self._model}"

    def complete_json(self, system: str, prompt: str, schema: dict[str, Any]) -> ModelReply:
        try:
            response = self._client.messages.create(
                model=self._model,
                max_tokens=16000,
                system=system,
                messages=[{"role": "user", "content": prompt}],
                # Reading a message is a small task: low effort keeps it quick
                output_config={"effort": "low", "format": {"type": "json_schema", "schema": schema}},
            )
        except Exception as exc:
            raise _unavailable(exc) from exc

        problem = {
            "refusal": "The model declined to answer",
            "max_tokens": "The model's reply was cut off before it finished",
            "schema_enforcement_failed": "The model could not answer in the form asked for",
        }.get(response.stop_reason, "")
        return ModelReply(
            text=next((block.text for block in response.content if block.type == "text"), ""),
            problem=problem,
            input_tokens=response.usage.input_tokens,
            output_tokens=response.usage.output_tokens,
        )


def configured_model() -> LanguageModel:
    """Return the model this deployment is set up to use.

    :raises ModelUnavailableError: If none is set up, or the settings are incomplete.
    """
    provider = os.getenv("AI_PROVIDER", "").strip().lower()
    model = os.getenv("AI_MODEL", "").strip()
    base_url = os.getenv("AI_BASE_URL", "").strip()
    api_key = os.getenv("AI_API_KEY", "").strip()

    if not provider:
        raise ModelUnavailableError("Reading orders with AI is not set up. Please use the order form")
    if provider not in ("openai-compatible", "claude"):
        raise ModelUnavailableError(f"AI_PROVIDER '{provider}' is not known; use openai-compatible or claude")
    if not model:
        raise ModelUnavailableError("AI_MODEL is not set")
    if provider == "claude":
        return ClaudeModel(model, api_key)
    if not base_url:
        raise ModelUnavailableError("AI_BASE_URL is not set, which openai-compatible needs")
    return OpenAICompatibleModel(model, base_url, api_key)
