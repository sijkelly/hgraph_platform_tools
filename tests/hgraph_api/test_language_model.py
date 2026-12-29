"""Tests for talking to AI models from different vendors (none is called)."""

import json
from types import SimpleNamespace

import httpx
import pytest

from hgraph_api.services.language_model import (
    ClaudeModel,
    ModelUnavailableError,
    OpenAICompatibleModel,
    configured_model,
)
from hgraph_api.services.nlp_order_parser import ORDER_FIELDS, OUTPUT_SCHEMA, parse_order_text

_REPLY = json.dumps(
    {
        **{name: None for name in (*ORDER_FIELDS, "notes")},
        "side": {"value": "Buy", "confidence": 0.9},
        "quantity": {"value": "10000", "confidence": 1},
    }
)


def _openai_style(content=_REPLY, finish_reason="stop", status=200, **message):
    """A model behind an OpenAI-style server that gives one canned answer, and the requests it received."""
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        body = {
            "choices": [{"message": {"content": content, **message}, "finish_reason": finish_reason}],
            "usage": {"prompt_tokens": 12, "completion_tokens": 3},
        }
        return httpx.Response(status, json=body)

    model = OpenAICompatibleModel("some-model", "http://host/v1/", "a-key", httpx.MockTransport(handle))
    return model, requests


def _claude(content=_REPLY, stop_reason="end_turn"):
    requests: list[dict] = []

    def create(**kwargs):
        requests.append(kwargs)
        return SimpleNamespace(
            content=[SimpleNamespace(type="thinking"), SimpleNamespace(type="text", text=content)],
            stop_reason=stop_reason,
            usage=SimpleNamespace(input_tokens=12, output_tokens=3),
        )

    return ClaudeModel("some-model", client=SimpleNamespace(messages=SimpleNamespace(create=create))), requests


@pytest.mark.parametrize("vendor", [_openai_style, _claude])
def test_every_vendor_gives_the_same_result(vendor):
    model, _ = vendor()
    usage: dict[str, int] = {}
    parsed = parse_order_text("buy 10k", model=model, usage=usage)
    assert parsed["side"] == {"value": "Buy", "confidence": 0.9}
    assert parsed["quantity"]["value"] == "10000"
    assert "price" not in parsed
    assert usage == {"input_tokens": 12, "output_tokens": 3}


def test_openai_style_request():
    model, requests = _openai_style()
    model.complete_json("the system prompt", "the message", OUTPUT_SCHEMA)
    (request,) = requests
    assert str(request.url) == "http://host/v1/chat/completions"
    assert request.headers["authorization"] == "Bearer a-key"
    body = json.loads(request.content)
    assert body["model"] == "some-model"
    assert [m["content"] for m in body["messages"]] == ["the system prompt", "the message"]
    assert body["response_format"]["json_schema"]["schema"] == OUTPUT_SCHEMA


def test_claude_request():
    model, requests = _claude()
    model.complete_json("the system prompt", "the message", OUTPUT_SCHEMA)
    (request,) = requests
    assert (request["model"], request["system"]) == ("some-model", "the system prompt")
    assert request["output_config"]["format"] == {"type": "json_schema", "schema": OUTPUT_SCHEMA}


@pytest.mark.parametrize(
    "model,expected",
    [
        (_openai_style(content=None, refusal="No")[0], "declined"),
        (_openai_style(finish_reason="content_filter")[0], "declined"),
        (_openai_style(finish_reason="length")[0], "cut off"),
        (_claude(stop_reason="refusal")[0], "declined"),
        (_claude(stop_reason="max_tokens")[0], "cut off"),
    ],
)
def test_an_incomplete_answer_is_never_used(model, expected):
    with pytest.raises(RuntimeError, match=expected):
        parse_order_text("buy 10k", model=model)


def test_a_failed_request_is_reported_without_the_servers_text():
    with pytest.raises(ModelUnavailableError) as failure:
        parse_order_text("buy 10k", model=_openai_style(status=401)[0])
    assert "HTTPStatusError" in str(failure.value) and "choices" not in str(failure.value)


def test_a_reply_in_a_markdown_block_is_read():
    assert parse_order_text("buy", model=_openai_style(f"```json\n{_REPLY}\n```")[0])["side"]["value"] == "Buy"


def test_a_number_is_accepted_as_a_value():
    reply = json.dumps({"quantity": {"value": 10000, "confidence": 0.5}})
    assert parse_order_text("buy", model=_openai_style(reply)[0])["quantity"]["value"] == "10000"


@pytest.mark.parametrize(
    "reply",
    [
        "Sure! Here is the order.",
        "",
        "[]",
        '{"side": "Buy"}',
        '{"side": {"value": "Buy"}}',
        '{"side": {"value": ["Buy"], "confidence": 0.9}}',
        '{"side": {"value": "Buy", "confidence": 95}}',
        '{"notes": {"text": "x"}}',
    ],
)
def test_a_reply_in_the_wrong_shape_is_refused(reply):
    with pytest.raises(RuntimeError, match="could not be read"):
        parse_order_text("buy", model=_openai_style(reply)[0])


@pytest.mark.parametrize(
    "settings,expected",
    [
        ({}, "not set up"),
        ({"AI_PROVIDER": "acme"}, "not known"),
        ({"AI_PROVIDER": "claude"}, "AI_MODEL"),
        ({"AI_PROVIDER": "openai-compatible", "AI_MODEL": "m"}, "AI_BASE_URL"),
    ],
)
def test_missing_settings_are_named(monkeypatch, settings, expected):
    for name in ("AI_PROVIDER", "AI_MODEL", "AI_BASE_URL", "AI_API_KEY"):
        monkeypatch.setenv(name, settings.get(name, ""))
    with pytest.raises(ModelUnavailableError, match=expected):
        configured_model()


@pytest.mark.parametrize(
    "provider,kind",
    [
        ("claude", ClaudeModel),
        ("openai-compatible", OpenAICompatibleModel),
        ("OpenAI-Compatible", OpenAICompatibleModel),
    ],
)
def test_the_settings_choose_the_model(monkeypatch, provider, kind):
    monkeypatch.setenv("AI_PROVIDER", provider)
    monkeypatch.setenv("AI_MODEL", "m")
    monkeypatch.setenv("AI_BASE_URL", "http://host/v1")
    monkeypatch.setenv("AI_API_KEY", "k")
    assert isinstance(configured_model(), kind)
