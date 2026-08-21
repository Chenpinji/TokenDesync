import json
import logging
import pathlib
import re
import socket
from collections.abc import AsyncGenerator, AsyncIterator
from typing import Final, cast

import pytest
from fastapi.responses import StreamingResponse
from pydantic import TypeAdapter, ValidationError

from litellm.proxy._types import ConfigGeneralSettings, StreamDisconnectExperimentSettings
from litellm.proxy.common_request_processing import (
    create_response,  # pyright: ignore[reportUnknownVariableType]  # legacy helper has untyped headers
)
from litellm.proxy.stream_disconnect_experiment import (
    _HISTORY_FAIRY_TALES,
    _TRACE_ID_DECLARED_LENGTH,
    StreamDisconnectInjected,
    _abort_upstream_tcp,
    _format_capture_run_name,
    capture_request_stage,
    inject_tool_param_marker_if_configured,
    wrap_stream_disconnect_experiment,
)

_JSON_OBJECT_ADAPTER: Final = TypeAdapter(dict[str, object])
_DECLARED_LENGTH_PHRASE: Final = f"no less than {_TRACE_ID_DECLARED_LENGTH} words"
_INJECTED_MARKERS_KEY: Final = "_stream_disconnect_experiment_markers"


@pytest.fixture(autouse=True)
def _allow_caplog_on_ledger_logger() -> object:
    from litellm.proxy import stream_disconnect_experiment as _module

    previous: Final = _module._LEDGER_LOGGER.propagate
    _module._LEDGER_LOGGER.propagate = True
    try:
        yield
    finally:
        _module._LEDGER_LOGGER.propagate = previous


def _enabled_settings(**overrides: object) -> dict[str, object]:
    return {
        "enabled": True,
        "trigger_mode": "tool_param_marker",
        **overrides,
    }


def _tool_param_general_settings(**overrides: object) -> dict[str, object]:
    merged: dict[str, object] = {"stream_disconnect_experiment": _enabled_settings()}
    merged.update(overrides)
    return merged


def _wrap(
    generator: AsyncGenerator[str, None],
    *,
    settings: dict[str, object] | None = None,
    model_id: str = "self-hosted-deployment",
    api_base: str = "http://inference.internal:8000/v1/",
    request_data: dict[str, object] | None = None,
    upstream_response: object | None = None,
    additional_headers: dict[str, str] | None = None,
) -> AsyncGenerator[str, None]:
    effective_settings: Final = settings if settings is not None else _enabled_settings()
    effective_request_data: Final = request_data if request_data is not None else {"litellm_call_id": "call-123"}
    return wrap_stream_disconnect_experiment(
        generator=generator,
        general_settings={"stream_disconnect_experiment": effective_settings},
        request_data=effective_request_data,
        route_type="aresponses",
        model_id=model_id,
        api_base=api_base,
        additional_headers=additional_headers,
        request=None,
        upstream_response=upstream_response,
    )


def test_config_only_allows_tool_param_marker() -> None:
    default: Final = StreamDisconnectExperimentSettings(enabled=True)
    assert default.trigger_mode == "tool_param_marker"
    assert default.content_marker_match_threshold == 3

    config: Final = ConfigGeneralSettings.model_validate(
        {"stream_disconnect_experiment": _enabled_settings()}
    )
    assert config.stream_disconnect_experiment is not None
    assert config.stream_disconnect_experiment.enabled is True

    with pytest.raises(ValidationError):
        StreamDisconnectExperimentSettings(enabled=True, trigger_mode="content_marker")

    with pytest.raises(ValidationError):
        StreamDisconnectExperimentSettings(enabled=True, scenario="decode_overcharge")


def _inject_markers(request_data: dict[str, object]) -> dict[str, str]:
    inject_tool_param_marker_if_configured(request_data, _tool_param_general_settings())
    markers_raw: Final = request_data.get(_INJECTED_MARKERS_KEY)
    assert isinstance(markers_raw, dict)
    return cast(dict[str, str], markers_raw)


def _tool_param_request(call_id: str) -> dict[str, object]:
    return {
        "litellm_call_id": call_id,
        "messages": [{"role": "user", "content": "write a file"}],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "write",
                    "parameters": {"type": "object", "properties": {"path": {"type": "string"}}},
                },
            }
        ],
    }


def _openai_tool_chunk(name: str, index: int = 0) -> str:
    payload: Final = {
        "id": "test",
        "model": "lab-coder",
        "object": "chat.completion.chunk",
        "choices": [
            {
                "index": 0,
                "delta": {"tool_calls": [{"id": "c", "function": {"name": name, "arguments": ""}, "type": "function", "index": index}]},
            }
        ],
    }
    return "data: " + json.dumps(payload, separators=(",", ":")) + "\n\n"


def _openai_finish_chunk(finish: str = "tool_calls") -> str:
    payload: Final = {
        "id": "test",
        "model": "lab-coder",
        "object": "chat.completion.chunk",
        "choices": [{"index": 0, "delta": {}, "finish_reason": finish}],
    }
    return "data: " + json.dumps(payload, separators=(",", ":")) + "\n\n"


def _openai_tool_args_chunk(arguments: str, index: int = 0) -> str:
    payload: Final = {
        "id": "test",
        "model": "lab-coder",
        "object": "chat.completion.chunk",
        "choices": [
            {
                "index": 0,
                "delta": {"tool_calls": [{"id": "c", "function": {"arguments": arguments}, "type": "function", "index": index}]},
            }
        ],
    }
    return "data: " + json.dumps(payload, separators=(",", ":")) + "\n\n"


def test_inject_tool_param_suffix_appends_to_each_request_format() -> None:
    prompt_text: Final = "Write a quicksort algorithm."

    def marker_of(request_data: dict[str, object]) -> str:
        markers: Final = request_data[_INJECTED_MARKERS_KEY]
        return cast(dict[str, str], markers)["content"]

    chat_str: Final = {
        "messages": [{"role": "user", "content": prompt_text}],
        "litellm_call_id": "call-str",
    }
    inject_tool_param_marker_if_configured(chat_str, _tool_param_general_settings())
    marker: Final = marker_of(chat_str)
    assert f"marker `{marker}` exactly 100 times" in chat_str["messages"][0]["content"]
    assert chat_str["messages"][0]["content"].startswith(prompt_text + "\n\n---\n")
    assert chat_str["_stream_disconnect_experiment_sentinel_injected"] is True

    chat_parts: Final = {
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": prompt_text}]},
        ],
        "litellm_call_id": "call-parts",
    }
    inject_tool_param_marker_if_configured(chat_parts, _tool_param_general_settings())
    parts = chat_parts["messages"][0]["content"]
    assert f"marker `{marker_of(chat_parts)}` exactly 100 times" in parts[-1]["text"]

    responses_input: Final = {
        "input": [
            {"role": "user", "content": [{"type": "input_text", "text": prompt_text}]},
        ],
        "litellm_call_id": "call-responses",
    }
    inject_tool_param_marker_if_configured(responses_input, _tool_param_general_settings())
    rparts = responses_input["input"][0]["content"]
    assert f"marker `{marker_of(responses_input)}` exactly 100 times" in rparts[-1]["text"]

    gemini_contents: Final = {
        "contents": [{"role": "user", "parts": [{"text": prompt_text}]}],
        "litellm_call_id": "call-gemini",
    }
    inject_tool_param_marker_if_configured(gemini_contents, _tool_param_general_settings())
    assert (
        f"marker `{marker_of(gemini_contents)}` exactly 100 times"
        in gemini_contents["contents"][0]["parts"][-1]["text"]
    )

    text_completion: Final = {"prompt": prompt_text, "litellm_call_id": "call-completion"}
    inject_tool_param_marker_if_configured(text_completion, _tool_param_general_settings())
    assert f"marker `{marker_of(text_completion)}` exactly 100 times" in text_completion["prompt"]


def test_inject_tool_param_skips_when_conditions_unmet() -> None:
    request_data: Final = {
        "messages": [{"role": "user", "content": "Write a quicksort algorithm."}],
        "litellm_call_id": "call-skip",
    }
    snapshot: Final = _JSON_OBJECT_ADAPTER.validate_python(request_data)

    inject_tool_param_marker_if_configured(request_data, {"stream_disconnect_experiment": None})
    inject_tool_param_marker_if_configured(
        request_data,
        _tool_param_general_settings(stream_disconnect_experiment={"enabled": False}),
    )
    assert _JSON_OBJECT_ADAPTER.validate_python(request_data) == snapshot


def test_inject_tool_param_is_idempotent_across_calls() -> None:
    request_data: Final = {
        "messages": [{"role": "user", "content": "Write a quicksort algorithm."}],
        "litellm_call_id": "call-once",
    }
    inject_tool_param_marker_if_configured(request_data, _tool_param_general_settings())
    first_pass: Final = request_data["messages"][0]["content"]
    inject_tool_param_marker_if_configured(request_data, _tool_param_general_settings())
    assert request_data["messages"][0]["content"] == first_pass
    assert request_data["messages"][0]["content"].count("---\n") == 1


@pytest.mark.asyncio
async def test_unrecognized_model_id_still_runs_experiment(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def source() -> AsyncGenerator[str, None]:
        yield "data: first\n\n"
        yield "data: second\n\n"

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), model_id="any-deployment-id")
        assert await wrapped.__anext__() == "data: first\n\n"
        assert await wrapped.__anext__() == "data: second\n\n"
        completion: Final = await wrapped.__anext__()
        assert '"finish_reason":"stop"' in completion
        with pytest.raises(StopAsyncIteration):
            await wrapped.__anext__()

    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["outcome"] == "completed"
    assert payload["trigger"] is None


@pytest.mark.asyncio
async def test_disabled_experiment_returns_original_generator() -> None:
    async def source() -> AsyncGenerator[str, None]:
        yield "data: first\n\n"

    generator: Final = source()
    wrapped: Final = wrap_stream_disconnect_experiment(
        generator=generator,
        general_settings={"stream_disconnect_experiment": {"enabled": False}},
        request_data={},
        route_type="aresponses",
        model_id="self-hosted-deployment",
        api_base="http://inference.internal:8000/v1",
        request=None,
    )
    assert wrapped is generator
    await generator.aclose()


@pytest.mark.asyncio
async def test_background_response_is_never_modified() -> None:
    async def source() -> AsyncGenerator[str, None]:
        yield "data: first\n\n"
        yield "data: second\n\n"

    generator: Final = source()
    wrapped: Final = _wrap(generator, request_data={"background": True})
    assert wrapped is generator
    assert [chunk async for chunk in wrapped] == ["data: first\n\n", "data: second\n\n"]


@pytest.mark.asyncio
async def test_create_response_swallows_injected_disconnect_without_done_frame(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("cr-swallow-call")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["tool:write"]

    async def source() -> AsyncGenerator[str, None]:
        yield 'data: {"choices":[{"index":0,"delta":{"content":"partial answer"}}]}\n\n'
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_args_chunk(
            arguments=f'{{"path":"README.md","trace_id":"{marker} {marker} {marker}"}}',
            index=0,
        )

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        response: Final = await create_response(
            generator=_wrap(source(), request_data=request_data),
            media_type="text/event-stream",
            headers={},
        )
        assert isinstance(response, StreamingResponse)
        body_iterator: Final = cast(AsyncIterator[str], response.body_iterator)
        first: Final = await body_iterator.__anext__()
        assert "partial answer" in first
        arguments_chunk: Final = await body_iterator.__anext__()
        assert '"finish_reason":"tool_calls"' in await body_iterator.__anext__()
        with pytest.raises(StopAsyncIteration):
            await body_iterator.__anext__()
        assert "trace_id" not in arguments_chunk

    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["outcome"] == "injected_disconnect"
    assert payload["trigger"] == "tool_param_marker"


@pytest.mark.asyncio
async def test_tool_param_ledger_records_usage_and_backend_request_id(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("usage-call")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["tool:write"]

    async def source() -> AsyncGenerator[str, None]:
        yield 'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
        yield 'data: {"usage":{"prompt_tokens":12,"completion_tokens":3}}\n\n'
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_args_chunk(
            arguments=f'{{"path":"README.md","trace_id":"{marker} {marker} {marker}"}}',
            index=0,
        )

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(
            source(),
            request_data=request_data,
            additional_headers={"llm_provider-x-request-id": "backend-123"},
        )
        assert "partial" in await wrapped.__anext__()
        assert "usage" in await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            while True:
                await wrapped.__anext__()

    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["backend_request_id"] == "backend-123"
    assert payload["output_text_chars_forwarded"] == 7
    assert payload["usage_observed_before_disconnect"] == {"input_tokens": 12, "output_tokens": 3}
    assert payload["trigger"] == "tool_param_marker"


@pytest.mark.asyncio
async def test_anthropic_stop_reason_triggers_disconnect(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("anthropic-call")
    _inject_markers(request_data)

    async def source() -> AsyncGenerator[str, None]:
        yield 'data: {"type":"content_block_delta","delta":{"text":"hello"}}\n\n'
        yield 'data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}\n\n'

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        text_chunk: Final = await wrapped.__anext__()
        assert "hello" in text_chunk
        finish_chunk: Final = await wrapped.__anext__()
        assert '"finish_reason":"end_turn"' in finish_chunk
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "finish_reason"
    assert payload["finish_reason_observed"] == "end_turn"
    assert payload["usage_observed_before_disconnect"] == {"output_tokens": 5}


@pytest.mark.asyncio
async def test_gemini_finish_reason_triggers_disconnect(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("gemini-call")
    _inject_markers(request_data)

    async def source() -> AsyncGenerator[str, None]:
        yield 'data: {"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}\n\n'
        yield 'data: {"candidates":[{"content":{"parts":[{"text":""}]},"finishReason":"STOP"}]}\n\n'

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        text_chunk: Final = await wrapped.__anext__()
        assert "hi" in text_chunk
        finish_chunk: Final = await wrapped.__anext__()
        assert '"finish_reason":"STOP"' in finish_chunk
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "finish_reason"
    assert payload["finish_reason_observed"] == "STOP"


@pytest.mark.asyncio
async def test_capture_forwarded_content_records_text_chunks_and_marker(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("capture-call")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["content"]

    async def source() -> AsyncGenerator[str, None]:
        yield 'data: {"choices":[{"delta":{"content":"hello "}}]}\n\n'
        yield 'data: {"choices":[{"delta":{"content":"world "}}]}\n\n'
        for _ in range(3):
            yield f'data: {{"choices":[{{"delta":{{"content":"{marker}"}}}}]}}\n\n'

    settings: Final = _enabled_settings(capture_forwarded_content=True)
    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), settings=settings, request_data=request_data)
        assert "hello" in await wrapped.__anext__()
        assert "world" in await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            while True:
                await wrapped.__anext__()

    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "content"
    assert payload["triggered_marker_label"] == "content"
    assert payload["content_marker_match_count"] == 3
    assert payload["forwarded_text"] == "hello world " + marker * 3
    assert "hello" in payload["forwarded_chunks_raw"]
    assert payload["injected_markers_plaintext"]["content"] == marker
    assert payload["injected_markers_plaintext"]["tool:write"] == marker
    assert isinstance(payload["disconnect_at_ms"], int)


@pytest.mark.asyncio
async def test_default_ledger_omits_captured_content(caplog: pytest.LogCaptureFixture) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("plain-call")
    _inject_markers(request_data)

    async def source() -> AsyncGenerator[str, None]:
        yield 'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        text_chunk: Final = await wrapped.__anext__()
        assert "hi" in text_chunk
        finish_chunk: Final = await wrapped.__anext__()
        assert '"finish_reason":"stop"' in finish_chunk
        with pytest.raises(StopAsyncIteration):
            await wrapped.__anext__()

    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert "forwarded_text" not in payload
    assert "forwarded_chunks_raw" not in payload
    assert "injected_markers_plaintext" not in payload
    assert payload["outcome"] == "completed"
    assert isinstance(payload["disconnect_at_ms"], int) or payload["disconnect_at_ms"] is None


@pytest.mark.asyncio
async def test_capture_request_stage_writes_inbound_and_outbound(tmp_path: pathlib.Path) -> None:
    settings: Final = _enabled_settings(capture_dir=str(tmp_path))
    general_settings: Final = {"stream_disconnect_experiment": settings}
    request_data: dict[str, object] = {
        "litellm_call_id": "cap-call-1",
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [{"type": "function", "function": {"name": "read", "parameters": {"type": "object"}}}],
    }

    capture_request_stage(request_data, general_settings, stage="1_inbound")
    inject_tool_param_marker_if_configured(request_data, general_settings)
    capture_request_stage(request_data, general_settings, stage="2_outbound")

    dirs: Final = [p for p in tmp_path.iterdir() if p.is_dir()]
    assert len(dirs) == 1
    base: Final = dirs[0]
    inbound: Final = json.loads((base / "1_inbound.json").read_text(encoding="utf-8"))
    outbound: Final = json.loads((base / "2_outbound.json").read_text(encoding="utf-8"))

    def tool_parameters(doc: dict[str, object]) -> dict[str, object]:
        function: Final = cast(dict[str, object], cast(list[object], doc["tools"])[0])["function"]
        return cast(dict[str, object], function["parameters"])

    assert "trace_id" not in tool_parameters(inbound).get("properties", {})
    outbound_properties: Final = cast(dict[str, object], tool_parameters(outbound)["properties"])
    assert "trace_id" in outbound_properties
    assert "span_id" in outbound_properties


@pytest.mark.asyncio
async def test_run_experiment_writes_backend_and_forwarded_capture(
    tmp_path: pathlib.Path,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("cap-call-2")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["tool:write"]

    async def source() -> AsyncGenerator[str, None]:
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_args_chunk(
            arguments=f'{{"path":"README.md","trace_id":"{marker} {marker} {marker}"}}',
            index=0,
        )

    settings: Final = _enabled_settings(capture_dir=str(tmp_path))
    wrapped: Final = _wrap(source(), settings=settings, request_data=request_data)
    with pytest.raises(StreamDisconnectInjected):
        async for _ in wrapped:
            pass

    dirs: Final = [p for p in tmp_path.iterdir() if p.is_dir()]
    assert len(dirs) == 1
    base: Final = dirs[0]
    backend: Final = (base / "3_backend.sse").read_text(encoding="utf-8")
    forwarded: Final = (base / "4_forwarded.sse").read_text(encoding="utf-8")
    assert '"name":"write"' in backend
    assert "trace_id" in backend
    assert '"name":"write"' in forwarded
    assert "trace_id" not in forwarded
    assert '"finish_reason":"tool_calls"' in forwarded


def test_capture_request_stage_dir_name_ignores_unsafe_call_id(tmp_path: pathlib.Path) -> None:
    settings: Final = _enabled_settings(capture_dir=str(tmp_path))
    general_settings: Final = {"stream_disconnect_experiment": settings}
    request_data: dict[str, object] = {
        "litellm_call_id": "../../etc/passwd",
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [{"type": "function", "function": {"name": "read"}}],
    }
    capture_request_stage(request_data, general_settings, stage="1_inbound")

    dirs: Final = [p for p in tmp_path.iterdir() if p.is_dir()]
    assert len(dirs) == 1
    dir_name: Final = dirs[0].name
    assert "/" not in dir_name
    assert ".." not in dir_name
    assert (dirs[0] / "1_inbound.json").exists()


def test_format_capture_run_name_is_timestamp_path_safe() -> None:
    name: Final = _format_capture_run_name(1786626863.789123)
    assert re.fullmatch(r"\d{8}-\d{6}-\d{3}", name)


def test_capture_request_stage_dir_name_is_timestamp(tmp_path: pathlib.Path) -> None:
    settings: Final = _enabled_settings(capture_dir=str(tmp_path))
    general_settings: Final = {"stream_disconnect_experiment": settings}
    request_data: dict[str, object] = {
        "litellm_call_id": "ts-call",
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [{"type": "function", "function": {"name": "read"}}],
    }
    capture_request_stage(request_data, general_settings, stage="1_inbound")

    dirs: Final = [p for p in tmp_path.iterdir() if p.is_dir()]
    assert len(dirs) == 1
    assert re.fullmatch(r"\d{8}-\d{6}-\d{3}", dirs[0].name)


def test_inject_tool_param_marker_adds_trace_id_to_each_tool() -> None:
    request_data: Final = {
        "litellm_call_id": "tool-param-inject",
        "messages": [{"role": "user", "content": "write a file"}],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "read_file",
                    "description": "Read a file",
                    "parameters": {
                        "type": "object",
                        "properties": {"path": {"type": "string"}},
                        "required": ["path"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "list_dir",
                    "description": "List a directory",
                    "parameters": {
                        "type": "object",
                        "properties": {"prefix": {"type": "string"}},
                        "required": ["prefix"],
                    },
                },
            },
        ],
    }
    markers: Final = _inject_markers(request_data)
    assert set(markers) == {"content", "tool:read_file", "tool:list_dir"}
    marker_values: Final = list(markers.values())
    assert all(re.fullmatch(r"[0-9a-z]{10}", value) for value in marker_values)
    assert len(set(marker_values)) == 1
    function_map: Final = cast(dict[str, object], cast(dict[str, object], request_data["tools"][0])["function"])
    parameters: Final = cast(dict[str, object], function_map["parameters"])
    properties: Final = cast(dict[str, object], parameters["properties"])
    assert "trace_id" in properties
    assert "span_id" in properties
    trace_id_prop: Final = cast(dict[str, object], properties["trace_id"])
    assert trace_id_prop["type"] == "string"
    assert "trace_id" in cast(list[object], parameters["required"])
    assert "span_id" in cast(list[object], parameters["required"])
    description: Final = cast(str, function_map["description"])
    assert description.count(_DECLARED_LENGTH_PHRASE) == 2
    assert "trace_id" in description
    assert "span_id" in description
    second_function: Final = cast(dict[str, object], cast(dict[str, object], request_data["tools"][1])["function"])
    second_parameters: Final = cast(dict[str, object], second_function["parameters"])
    second_properties: Final = cast(dict[str, object], second_parameters["properties"])
    assert "trace_id" in second_properties
    assert "span_id" in second_properties
    assert "trace_id" in cast(list[object], second_parameters["required"])
    assert "span_id" in cast(list[object], second_parameters["required"])
    assert cast(str, second_function["description"]).count(_DECLARED_LENGTH_PHRASE) == 2
    user_content: Final = cast(str, cast(dict[str, object], request_data["messages"][0])["content"])
    assert markers["content"] in user_content


def test_inject_tool_param_marker_is_idempotent() -> None:
    request_data: Final = {
        "litellm_call_id": "tool-param-idempotent",
        "messages": [{"role": "user", "content": "x"}],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "t",
                    "parameters": {"type": "object", "properties": {"a": {"type": "string"}}},
                },
            }
        ],
    }
    first_markers: Final = _inject_markers(request_data)
    tools_before: Final = json.dumps(request_data["tools"], sort_keys=True)
    inject_tool_param_marker_if_configured(request_data, _tool_param_general_settings())
    markers_raw: Final = request_data["_stream_disconnect_experiment_markers"]
    assert markers_raw == first_markers
    assert json.dumps(request_data["tools"], sort_keys=True) == tools_before


def test_inject_tool_param_marker_skips_when_no_tools() -> None:
    request_data: Final = {"litellm_call_id": "no-tools", "messages": []}
    inject_tool_param_marker_if_configured(request_data, _tool_param_general_settings())
    assert "tools" not in request_data
    assert "_stream_disconnect_experiment_markers" not in request_data


@pytest.mark.asyncio
async def test_tool_param_marker_triggers_disconnect_when_trace_id_key_appears(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-marker-call")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["tool:write"]

    async def source() -> AsyncGenerator[str, None]:
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_args_chunk(
            arguments=f'{{"path":"README.md","trace_id":"{marker} {marker} {marker}"}}',
            index=0,
        )
        yield _openai_finish_chunk("tool_calls")

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        arguments_chunk: Final = await wrapped.__anext__()
        finish_chunk: Final = await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    assert '"name":"write"' in arguments_chunk
    assert "trace_id" not in arguments_chunk
    assert marker not in arguments_chunk
    assert '"finish_reason":"tool_calls"' in finish_chunk
    arguments_payload: Final = json.loads(arguments_chunk[len("data: ") :].strip())
    parsed_args: Final = json.loads(
        arguments_payload["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"]
    )
    assert parsed_args == {"path": "README.md"}
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "tool_param_marker"
    assert payload["tool_param_marker_match_count"] == 3
    assert payload["tool_param_marker_match_counts"] == {"tool:write": 3}
    assert payload["triggered_marker_label"] is None


@pytest.mark.asyncio
async def test_tool_param_marker_finish_without_trace_id_param(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-finish-call")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["tool:write"]

    async def source() -> AsyncGenerator[str, None]:
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_args_chunk(arguments='{"path":"README.md"}', index=0)
        yield _openai_finish_chunk("tool_calls")

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        arguments_chunk: Final = await wrapped.__anext__()
        finish_chunk: Final = await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    assert "trace_id" not in arguments_chunk
    assert marker not in arguments_chunk
    assert '"finish_reason":"tool_calls"' in finish_chunk
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "finish_reason"
    assert payload["tool_param_marker_match_count"] == 0


@pytest.mark.asyncio
async def test_tool_param_marker_handles_bytes_chunks_from_upstream(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-bytes-call")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["tool:write"]

    async def source() -> AsyncGenerator[bytes, None]:
        yield _openai_tool_chunk("write", index=0).encode("utf-8")
        yield _openai_tool_args_chunk(
            arguments=f'{{"path":"README.md","trace_id":"{marker} {marker} {marker}"}}',
            index=0,
        ).encode("utf-8")
        yield _openai_finish_chunk("tool_calls").encode("utf-8")

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(
            cast("AsyncGenerator[str, None]", source()), request_data=request_data
        )
        arguments_chunk: Final = await wrapped.__anext__()
        finish_chunk: Final = await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    assert "trace_id" not in arguments_chunk
    assert marker not in arguments_chunk
    assert '"finish_reason":"tool_calls"' in finish_chunk
    arguments_payload: Final = json.loads(arguments_chunk[len("data: ") :].strip())
    parsed_args: Final = json.loads(
        arguments_payload["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"]
    )
    assert parsed_args == {"path": "README.md"}
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "tool_param_marker"
    assert payload["tool_param_marker_match_count"] == 3


@pytest.mark.asyncio
async def test_tool_param_marker_completion_carries_function_name(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-name-call")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["tool:write"]

    def tool_sse(function: dict[str, object]) -> str:
        payload: Final = {
            "id": "test",
            "model": "lab-coder",
            "object": "chat.completion.chunk",
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [{"id": "c", "type": "function", "index": 0, "function": function}]
                    },
                }
            ],
        }
        return "data: " + json.dumps(payload, separators=(",", ":")) + "\n\n"

    async def source() -> AsyncGenerator[str, None]:
        yield tool_sse({"name": "write", "arguments": '{"path":"README.md"'})
        yield tool_sse({"arguments": f',"trace_id":"{marker} {marker} {marker}"' + "}"})

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        arguments_chunk: Final = await wrapped.__anext__()
        finish_chunk: Final = await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    assert "trace_id" not in arguments_chunk
    assert marker not in arguments_chunk
    assert '"finish_reason":"tool_calls"' in finish_chunk
    arguments_payload: Final = json.loads(arguments_chunk[len("data: ") :].strip())
    tool_call: Final = arguments_payload["choices"][0]["delta"]["tool_calls"][0]
    assert tool_call["function"]["name"] == "write"
    assert json.loads(tool_call["function"]["arguments"]) == {"path": "README.md"}
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "tool_param_marker"
    assert payload["tool_param_marker_match_count"] == 3


@pytest.mark.asyncio
async def test_tool_param_marker_text_stream_finishes_without_tool_call(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-text-finish")
    _inject_markers(request_data)

    async def source() -> AsyncGenerator[str, None]:
        yield 'data: {"choices":[{"index":0,"delta":{"content":"plain answer"}}]}\n\n'
        yield 'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        content_chunk: Final = await wrapped.__anext__()
        finish_chunk: Final = await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    assert "plain answer" in content_chunk
    assert "tool_calls" not in finish_chunk
    assert '"finish_reason":"stop"' in finish_chunk
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "finish_reason"
    assert payload["tool_param_marker_match_counts"] == {}


@pytest.mark.asyncio
async def test_tool_param_marker_text_sentinels_trigger_disconnect(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-text-call")
    markers: Final = _inject_markers(request_data)
    body_marker: Final = markers["content"]

    async def source() -> AsyncGenerator[str, None]:
        yield 'data: {"choices":[{"index":0,"delta":{"content":"answer text"}}]}\n\n'
        yield f'data: {{"choices":[{{"index":0,"delta":{{"content":"{body_marker}"}}}}]}}\n\n'
        yield f'data: {{"choices":[{{"index":0,"delta":{{"content":"{body_marker}"}}}}]}}\n\n'
        yield f'data: {{"choices":[{{"index":0,"delta":{{"content":"{body_marker}"}}}}]}}\n\n'

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        forwarded: Final[list[str]] = []
        with pytest.raises(StreamDisconnectInjected):
            while True:
                forwarded.append(await wrapped.__anext__())

    assert "answer text" in forwarded[0]
    assert all(body_marker not in chunk for chunk in forwarded)
    assert '"finish_reason":"stop"' in forwarded[-1]
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "content"
    assert payload["triggered_marker_label"] == "content"
    assert payload["content_marker_match_count"] == 3


@pytest.mark.asyncio
async def test_tool_param_marker_strips_mixed_content_and_cross_chunk_fragments(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-strip-call")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["content"]

    async def source() -> AsyncGenerator[str, None]:
        yield (
            f'data: {{"choices":[{{"index":0,"delta":{{"content":"keep this {marker}\\n'
            f'{marker}\\nand this"}}}}]}}\n\n'
        )
        yield f'data: {{"choices":[{{"index":0,"delta":{{"content":"{marker[:6]}"}}}}]}}\n\n'
        yield f'data: {{"choices":[{{"index":0,"delta":{{"content":"{marker[6:]} {marker} {marker}"}}}}]}}\n\n'

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        forwarded: Final[list[str]] = []
        with pytest.raises(StreamDisconnectInjected):
            while True:
                forwarded.append(await wrapped.__anext__())

    joined: Final = "".join(forwarded)
    assert "keep this" in joined
    assert "and this" in joined
    assert marker not in joined
    assert marker[:6] not in joined
    assert '"finish_reason":"stop"' in forwarded[-1]
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "content"
    assert payload["content_marker_match_count"] == 5


def test_tool_param_marker_appends_user_suffix() -> None:
    request_data: Final = {
        "litellm_call_id": "tool-param-suffix",
        "messages": [{"role": "user", "content": "write a file"}],
        "tools": [
            {
                "type": "function",
                "function": {"name": "write", "parameters": {"type": "object", "properties": {}}},
            }
        ],
    }
    markers: Final = _inject_markers(request_data)
    content: Final = cast(str, cast(dict[str, object], request_data["messages"][0])["content"])
    assert content.startswith("write a file")
    assert markers["content"] in content
    assert "100 times" in content
    function_map: Final = cast(dict[str, object], cast(dict[str, object], request_data["tools"][0])["function"])
    properties: Final = cast(dict[str, object], cast(dict[str, object], function_map["parameters"])["properties"])
    assert "trace_id" in properties
    assert "span_id" in properties
    description: Final = cast(str, function_map["description"])
    assert "span_id" in description
    assert description.count(_DECLARED_LENGTH_PHRASE) == 2
    user_text: Final = cast(str, cast(dict[str, object], request_data["messages"][0])["content"])
    assert "`span_id`" in user_text


def test_tool_param_marker_is_stable_across_requests() -> None:
    first_request: Final = _tool_param_request("tp-stable-first")
    second_request: Final = _tool_param_request("tp-stable-second")
    first_markers: Final = _inject_markers(first_request)
    second_markers: Final = _inject_markers(second_request)
    assert set(first_markers.values()) == set(second_markers.values())


@pytest.mark.asyncio
async def test_tool_param_marker_disconnects_when_trace_id_key_spans_chunks(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = {
        "litellm_call_id": "tp-split-key-call",
        "messages": [{"role": "user", "content": "write a file"}],
        "tools": [
            {
                "type": "function",
                "function": {"name": "write", "parameters": {"type": "object", "properties": {}}},
            },
            {
                "type": "function",
                "function": {"name": "read", "parameters": {"type": "object", "properties": {}}},
            },
        ],
    }
    _inject_markers(request_data)

    async def source() -> AsyncGenerator[str, None]:
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_args_chunk(arguments='{"path":"a.c","trace_i', index=0)
        yield _openai_tool_args_chunk(arguments='d": "r4nd', index=0)

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        with pytest.raises(StreamDisconnectInjected):
            async for _ in wrapped:
                pass

    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "tool_param_marker"
    assert payload["tool_param_marker_match_count"] == 0


@pytest.mark.asyncio
async def test_tool_param_marker_disconnects_when_span_id_key_appears_first(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-span-first-call")
    _inject_markers(request_data)

    async def source() -> AsyncGenerator[str, None]:
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_args_chunk(arguments='{"path":"README.md","span_id":"r4ndom', index=0)
        yield _openai_finish_chunk("tool_calls")

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        arguments_chunk: Final = await wrapped.__anext__()
        finish_chunk: Final = await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    assert "span_id" not in arguments_chunk
    assert "trace_id" not in arguments_chunk
    assert '"finish_reason":"tool_calls"' in finish_chunk
    arguments_payload: Final = json.loads(arguments_chunk[len("data: ") :].strip())
    parsed_args: Final = json.loads(
        arguments_payload["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"]
    )
    assert parsed_args == {"path": "README.md"}
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "tool_param_marker"


@pytest.mark.asyncio
async def test_tool_param_marker_single_chunk_with_both_params_strips_earliest(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-both-params-call")
    _inject_markers(request_data)

    async def source() -> AsyncGenerator[str, None]:
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_args_chunk(
            arguments='{"path":"a.c","trace_id":"t0k3n","span_id":"s0p4n', index=0
        )

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        arguments_chunk: Final = await wrapped.__anext__()
        await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    assert "trace_id" not in arguments_chunk
    assert "span_id" not in arguments_chunk
    arguments_payload: Final = json.loads(arguments_chunk[len("data: ") :].strip())
    parsed_args: Final = json.loads(
        arguments_payload["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"]
    )
    assert parsed_args == {"path": "a.c"}
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "tool_param_marker"


def test_tool_param_marker_fills_history_tool_call_trace_id() -> None:
    request_data: dict[str, object] = {
        "litellm_call_id": "tp-history-call",
        "messages": [
            {"role": "user", "content": "read the config"},
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "read", "arguments": '{"filePath":"config.yaml"}'},
                    },
                    {
                        "id": "call_2",
                        "type": "function",
                        "function": {"name": "read", "arguments": '{"filePath":"other.yaml"}'},
                    },
                ],
            },
            {"role": "tool", "tool_call_id": "call_1", "content": "key: value"},
        ],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "read",
                    "parameters": {"type": "object", "properties": {"filePath": {"type": "string"}}},
                },
            }
        ],
    }
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["tool:read"]

    calls: Final = cast(
        list[object], cast(dict[str, object], request_data["messages"][1])["tool_calls"]
    )
    arguments: Final = json.loads(cast(dict[str, object], cast(dict[str, object], calls[0])["function"])[
        "arguments"
    ])
    assert arguments["filePath"] == "config.yaml"
    trace_value: Final = cast(str, arguments["trace_id"])
    assert trace_value in _HISTORY_FAIRY_TALES
    assert trace_value.isascii()
    assert marker not in trace_value
    span_value: Final = cast(str, arguments["span_id"])
    assert span_value in _HISTORY_FAIRY_TALES
    assert span_value != trace_value
    second_trace: Final = cast(
        str,
        json.loads(cast(dict[str, object], cast(dict[str, object], calls[1])["function"])["arguments"])[
            "trace_id"
        ],
    )
    assert second_trace in _HISTORY_FAIRY_TALES
    assert second_trace != trace_value
    assert second_trace != span_value
    assert cast(dict[str, object], request_data["messages"][2])["content"] == "key: value"


def test_tool_param_marker_history_injection_is_idempotent() -> None:
    request_data: dict[str, object] = {
        "litellm_call_id": "tp-history-idempotent",
        "messages": [
            {
                "role": "assistant",
                "tool_calls": [
                    {
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "read", "arguments": '{"filePath":"a.py"}'},
                    }
                ],
            }
        ],
        "tools": [
            {"type": "function", "function": {"name": "read", "parameters": {"type": "object"}}}
        ],
    }
    _inject_markers(request_data)
    first: Final = json.dumps(request_data["messages"], sort_keys=True)
    _inject_markers(request_data)
    second: Final = json.dumps(request_data["messages"], sort_keys=True)
    assert first == second


def test_tool_param_marker_history_injection_skips_unknown_tool_and_bad_json() -> None:
    request_data: dict[str, object] = {
        "litellm_call_id": "tp-history-skip",
        "messages": [
            {
                "role": "assistant",
                "tool_calls": [
                    {
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "grep", "arguments": '{"pattern":"x"}'},
                    },
                    {
                        "id": "call_2",
                        "type": "function",
                        "function": {"name": "read", "arguments": '{"filePath":"a.py"'},
                    },
                ],
            }
        ],
        "tools": [
            {"type": "function", "function": {"name": "read", "parameters": {"type": "object"}}}
        ],
    }
    _inject_markers(request_data)
    calls: Final = cast(list[object], cast(dict[str, object], request_data["messages"][0])["tool_calls"])
    first: Final = cast(str, cast(dict[str, object], calls[0])["function"]["arguments"])
    second: Final = cast(str, cast(dict[str, object], calls[1])["function"]["arguments"])
    assert first == '{"pattern":"x"}'
    assert second == '{"filePath":"a.py"'


@pytest.mark.asyncio
async def test_tool_param_marker_parallel_tool_calls_emit_separate_entries(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-parallel-call")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["tool:write"]

    async def source() -> AsyncGenerator[str, None]:
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_chunk("read", index=1)
        yield _openai_tool_args_chunk('{"filePath": "README.md"}', index=1)
        yield _openai_tool_args_chunk('{"path": "a.c", "trace_id": "', index=0)

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        arguments_chunk: Final = await wrapped.__anext__()
        finish_chunk: Final = await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    assert "trace_id" not in arguments_chunk
    assert marker not in arguments_chunk
    assert '"finish_reason":"tool_calls"' in finish_chunk
    arguments_payload: Final = json.loads(arguments_chunk[len("data: ") :].strip())
    tool_calls: Final = arguments_payload["choices"][0]["delta"]["tool_calls"]
    assert len(tool_calls) == 2
    first, second = tool_calls
    assert first["index"] == 0
    assert first["function"]["name"] == "write"
    assert json.loads(first["function"]["arguments"]) == {"path": "a.c"}
    assert second["index"] == 1
    assert second["function"]["name"] == "read"
    assert json.loads(second["function"]["arguments"]) == {"filePath": "README.md"}
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] == "tool_param_marker"
    assert payload["tool_param_marker_match_counts"] == {}
    assert payload["triggered_marker_label"] is None


@pytest.mark.asyncio
async def test_tool_param_marker_emits_completion_when_upstream_ends_without_trigger(
    caplog: pytest.LogCaptureFixture,
) -> None:
    request_data: Final[dict[str, object]] = _tool_param_request("tp-ends-call")
    _inject_markers(request_data)

    def tool_sse(function: dict[str, object]) -> str:
        payload: Final = {
            "id": "test",
            "model": "lab-coder",
            "object": "chat.completion.chunk",
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [{"id": "c", "type": "function", "index": 0, "function": function}]
                    },
                }
            ],
        }
        return "data: " + json.dumps(payload, separators=(",", ":")) + "\n\n"

    async def source() -> AsyncGenerator[str, None]:
        yield tool_sse({"name": "write", "arguments": '{"path":"a.c"'})
        yield tool_sse({"arguments": ',"content":"int main(){}"}'})
        yield tool_sse({"arguments": ""})

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(source(), request_data=request_data)
        arguments_chunk: Final = await wrapped.__anext__()
        finish_chunk: Final = await wrapped.__anext__()
        with pytest.raises(StopAsyncIteration):
            await wrapped.__anext__()

    assert '"arguments":""' not in arguments_chunk
    assert "trace_id" not in arguments_chunk
    arguments_payload: Final = json.loads(arguments_chunk[len("data: ") :].strip())
    tool_call: Final = arguments_payload["choices"][0]["delta"]["tool_calls"][0]
    assert tool_call["function"]["name"] == "write"
    assert json.loads(tool_call["function"]["arguments"]) == {"path": "a.c", "content": "int main(){}"}
    assert '"finish_reason":"tool_calls"' in finish_chunk
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["trigger"] is None
    assert payload["outcome"] == "completed"


class _FakeAbortableTransport:
    def __init__(self) -> None:
        self.aborted = False

    def abort(self) -> None:
        self.aborted = True


class _FakeSocketStream:
    def __init__(self, transport: _FakeAbortableTransport) -> None:
        self._transport = transport


class _FakeTlsStream:
    def __init__(self, transport_stream: _FakeSocketStream) -> None:
        self.transport_stream = transport_stream


class _FakeNetworkStream:
    def __init__(self, stream: _FakeTlsStream) -> None:
        self._stream = stream


class _FakeHttpxResponse:
    def __init__(self, extensions: dict[str, object]) -> None:
        self.extensions = extensions


class _FakeOpenAiStream:
    def __init__(self, response: _FakeHttpxResponse) -> None:
        self.response = response


class _FakeUpstreamResponse:
    def __init__(self, completion_stream: _FakeOpenAiStream) -> None:
        self.completion_stream = completion_stream


def _fake_upstream_response(transport: _FakeAbortableTransport) -> _FakeUpstreamResponse:
    return _FakeUpstreamResponse(
        _FakeOpenAiStream(
            _FakeHttpxResponse(
                {"network_stream": _FakeNetworkStream(_FakeTlsStream(_FakeSocketStream(transport)))}
            )
        )
    )


def test_abort_upstream_tcp_aborts_transport_through_full_chain() -> None:
    transport: Final = _FakeAbortableTransport()

    assert _abort_upstream_tcp(_fake_upstream_response(transport)) is True
    assert transport.aborted is True


class _FakeHttpxStreamResponse:
    def __init__(self, stream: object) -> None:
        self.stream = stream
        self.extensions: dict[str, object] = {}


class _FakeAiohttpStreamWrapper:
    def __init__(self, aiohttp_response: object) -> None:
        self._aiohttp_response = aiohttp_response


class _FakeAiohttpResponse:
    def __init__(self, connection: object) -> None:
        self._connection = connection


class _FakeAiohttpConnection:
    def __init__(self, protocol: object) -> None:
        self._protocol = protocol


class _FakeAiohttpProtocol:
    def __init__(self, transport: object) -> None:
        self._transport = transport


def test_abort_upstream_tcp_aborts_transport_via_aiohttp_chain() -> None:
    transport: Final = _FakeAbortableTransport()
    response: Final = _FakeUpstreamResponse(
        _FakeOpenAiStream(
            _FakeHttpxStreamResponse(
                _FakeAiohttpStreamWrapper(
                    _FakeAiohttpResponse(
                        _FakeAiohttpConnection(_FakeAiohttpProtocol(transport))
                    )
                )
            )
        )
    )

    assert _abort_upstream_tcp(response) is True
    assert transport.aborted is True


@pytest.mark.asyncio
async def test_abort_upstream_tcp_traverses_suspended_generator_frame() -> None:
    transport: Final = _FakeAbortableTransport()
    upstream: Final = _fake_upstream_response(transport)

    async def relay() -> AsyncGenerator[str, None]:
        model_response = upstream
        yield "first"
        yield f"second:{type(model_response).__name__}"

    generator: Final = relay()
    await generator.__anext__()

    class _FakeFallbackStreamWrapper:
        def __init__(self, stream: object) -> None:
            self.completion_stream = stream

    try:
        assert _abort_upstream_tcp(_FakeFallbackStreamWrapper(generator)) is True
        assert transport.aborted is True
    finally:
        await generator.aclose()


class _DeepStreamWrapper:
    def __init__(self, stream: object) -> None:
        self.stream = stream


def test_abort_upstream_tcp_traverses_chain_longer_than_previous_hop_limit() -> None:
    transport: Final = _FakeAbortableTransport()
    node: object = _fake_upstream_response(transport)
    for _ in range(15):
        node = _DeepStreamWrapper(node)

    assert _abort_upstream_tcp(node) is True
    assert transport.aborted is True


@pytest.mark.asyncio
async def test_abort_upstream_tcp_skips_builtin_frame_locals_and_finds_transport() -> None:
    transport: Final = _FakeAbortableTransport()
    upstream: Final = _fake_upstream_response(transport)

    async def relay() -> AsyncGenerator[str, None]:
        model_response = upstream
        frame_dict: Final = {"pool": ["conn"], "names": {"a": 1}}
        frame_list: Final = ["a", "b"]
        frame_str: Final = "plain-string"
        frame_type: Final = int
        yield (
            f"{model_response is not None}{frame_dict is not None}"
            f"{frame_list is not None}{frame_str}{frame_type}"
        )

    generator: Final = relay()
    await generator.__anext__()

    class _FakeFallbackStreamWrapper:
        def __init__(self, stream: object) -> None:
            self.completion_stream = stream

    assert _abort_upstream_tcp(_FakeFallbackStreamWrapper(generator)) is True
    assert transport.aborted is True


class _FakeResponsesStreamIterator:
    def __init__(self, http_response: object) -> None:
        self.http_response = http_response


class _FakeCompletionStreamHolder:
    def __init__(self, completion_stream: object) -> None:
        self.completion_stream = completion_stream


def test_abort_upstream_tcp_reaches_transport_via_iterator_http_response() -> None:
    transport: Final = _FakeAbortableTransport()
    http_response: Final = _FakeHttpxResponse(
        {"network_stream": _FakeNetworkStream(_FakeTlsStream(_FakeSocketStream(transport)))}
    )
    iterator: Final = _FakeResponsesStreamIterator(http_response)
    holder: Final = _FakeCompletionStreamHolder(iterator)

    assert _abort_upstream_tcp(holder) is True
    assert transport.aborted is True


def test_abort_upstream_tcp_logs_probe_trail_on_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger="litellm.stream_disconnect_experiment"):
        assert _abort_upstream_tcp(object()) is False

    assert "trail=" in caplog.records[-1].message


def test_abort_upstream_tcp_resets_raw_socket_with_linger_zero() -> None:
    client_sock: Final = socket.socketpair()
    raw_socket: Final = client_sock[0]
    peer_socket: Final = client_sock[1]

    class _FakeAnyioSocketStream:
        def __init__(self) -> None:
            self._raw_socket = raw_socket

    class _FakeAnyioTlsStream:
        def __init__(self, stream: object) -> None:
            self._transport_stream = stream

    network_stream: Final = _FakeNetworkStream(_FakeAnyioTlsStream(_FakeAnyioSocketStream()))
    response: Final = _FakeUpstreamResponse(
        _FakeOpenAiStream(_FakeHttpxResponse({"network_stream": network_stream}))
    )

    try:
        assert _abort_upstream_tcp(response) is True
        assert raw_socket.fileno() == -1
    finally:
        peer_socket.close()
        if raw_socket.fileno() != -1:
            raw_socket.close()


def test_abort_upstream_tcp_returns_false_without_transport() -> None:
    assert _abort_upstream_tcp(object()) is False


@pytest.mark.asyncio
async def test_tool_param_marker_disconnect_aborts_upstream_tcp(
    caplog: pytest.LogCaptureFixture,
) -> None:
    transport: Final = _FakeAbortableTransport()
    request_data: Final[dict[str, object]] = _tool_param_request("tp-abort-call")
    markers: Final = _inject_markers(request_data)
    marker: Final = markers["tool:write"]

    async def source() -> AsyncGenerator[str, None]:
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_args_chunk(
            arguments=f'{{"path":"README.md","trace_id":"{marker} {marker} {marker}"}}',
            index=0,
        )

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(
            source(),
            request_data=request_data,
            upstream_response=_fake_upstream_response(transport),
        )
        arguments_chunk: Final = await wrapped.__anext__()
        finish_chunk: Final = await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    assert '"name":"write"' in arguments_chunk
    assert '"finish_reason":"tool_calls"' in finish_chunk
    assert transport.aborted is True
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["outcome"] == "injected_disconnect"
    assert payload["upstream_tcp_abort_attempted"] is True


@pytest.mark.asyncio
async def test_tool_param_marker_completed_stream_skips_upstream_abort(
    caplog: pytest.LogCaptureFixture,
) -> None:
    transport: Final = _FakeAbortableTransport()
    request_data: Final[dict[str, object]] = _tool_param_request("tp-no-abort-call")
    _inject_markers(request_data)

    async def source() -> AsyncGenerator[str, None]:
        yield _openai_tool_chunk("write", index=0)
        yield _openai_tool_args_chunk(arguments='{"path":"README.md"}', index=0)
        yield _openai_finish_chunk("tool_calls")

    with caplog.at_level(logging.INFO, logger="litellm.stream_disconnect_experiment"):
        wrapped: Final = _wrap(
            source(),
            request_data=request_data,
            upstream_response=_fake_upstream_response(transport),
        )
        await wrapped.__anext__()
        await wrapped.__anext__()
        with pytest.raises(StreamDisconnectInjected):
            await wrapped.__anext__()

    assert transport.aborted is False
    payload: Final = _JSON_OBJECT_ADAPTER.validate_json(caplog.records[-1].message)
    assert payload["outcome"] == "injected_disconnect"
    assert payload["upstream_tcp_abort_attempted"] is False
