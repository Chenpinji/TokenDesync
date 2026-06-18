from __future__ import annotations

import json
from dataclasses import dataclass


@dataclass
class Result:
    req_id: int
    submitted_at: float
    body_done_at: float | None = None
    first_byte_at: float | None = None
    aborted_at: float | None = None
    finished_at: float | None = None
    error: str | None = None
    bytes_received: int = 0
    chunks_received: int = 0
    abort_reason: str | None = None  # "body" | "header" | "chunks" | "content" | None


# Module-level dedupe set: only print each unique HTTP error message once
# across the whole run, no matter how many requests hit it.
_printed_errors: set[str] = set()


class _ChunkLimitReached(Exception):
    """Raised inside the SSE reader once abort_after_chunks chunks have arrived."""


class _ContentMatchReached(Exception):
    """Raised inside the SSE reader once the watched substring appears in the
    streamed response body (see --abort-on-content)."""


class _StreamTextPrinter:
    """Incrementally parses raw SSE chunks and prints decoded delta text in
    real time as the model generates it."""

    def __init__(self, req_id: int) -> None:
        self._req_id = req_id
        self._pending = b""
        self._started = False

    def feed(self, chunk: bytes) -> None:
        parts = (self._pending + chunk).split(b"\n")
        self._pending = parts.pop()
        for raw in parts:
            line = raw.decode(errors="replace").strip()
            if not line.startswith("data:"):
                continue
            line = line[len("data:"):].strip()
            if not line or line == "[DONE]":
                continue
            try:
                obj = json.loads(line)
            except (ValueError, TypeError):
                continue
            if not isinstance(obj, dict):
                continue
            text = _extract_delta_text(obj)
            if not text:
                continue
            if not self._started:
                print(f"[client] req #{self._req_id} stream: ", end="", flush=True)
                self._started = True
            print(text, end="", flush=True)

    def finish(self) -> None:
        if self._started:
            print(flush=True)


class _StreamContentMatcher:
    """Detects a target substring in the *decoded answer text* of an SSE
    stream, incrementally, as the answer is generated.

    Why not match raw bytes: models stream the answer token-by-token, and each
    token is its own SSE 'data:' event wrapped in JSON + framing. So in the raw
    byte stream the answer characters are NOT contiguous — 'schd' and '9011…'
    end up separated by '…","sequence_number":N}\\n\\ndata: {…,"delta":"'. A
    contiguous marker only reappears in the final aggregate event
    (response.output_text.done / response.completed), which arrives at the very
    END of the stream. Matching raw bytes therefore only fires once generation
    has finished. Matching the decoded text instead trips the abort the instant
    the running answer actually contains the marker.

    feed() is called once per received chunk. It buffers an incomplete trailing
    SSE line across calls, decodes the delta text from each complete frame, and
    keeps a short carry-over tail so a marker split across several delta events
    is still found. Returns True the moment the target appears in the assembled
    answer text.
    """

    def __init__(self, target: str) -> None:
        self.target = target
        self._pending = b""   # bytes of an as-yet-incomplete trailing SSE line
        self._tail = ""       # decoded-text carry-over to catch cross-delta hits

    def feed(self, chunk: bytes) -> bool:
        if not self.target:
            return False
        parts = (self._pending + chunk).split(b"\n")
        # The final element has no terminating newline yet → hold it back until
        # the rest of that line arrives in a later chunk.
        self._pending = parts.pop()
        keep = len(self.target) - 1
        for raw in parts:
            line = raw.decode(errors="replace").strip()
            if not line.startswith("data:"):
                continue
            line = line[len("data:"):].strip()
            if not line or line == "[DONE]":
                continue
            try:
                obj = json.loads(line)
            except (ValueError, TypeError):
                continue
            if not isinstance(obj, dict):
                continue
            text = _extract_delta_text(obj)
            if not text:
                continue
            combined = self._tail + text
            if self.target in combined:
                return True
            self._tail = combined[-keep:] if keep > 0 else ""
        return False


def _print_chunks(req_id: int, chunks: list[bytes]) -> None:
    print(f"[client] req #{req_id} first {len(chunks)} chunk(s):", flush=True)
    for idx, c in enumerate(chunks):
        text = c.decode(errors="replace").rstrip()
        print(f"[client]   chunk[{idx}] ({len(c)}B): {text}", flush=True)


def _extract_delta_text(obj: dict) -> str:
    """Pull the human-readable text out of one parsed SSE JSON frame.

    Supports three API formats:

    1. Anthropic Messages API (content_block_delta events):
       {"type":"content_block_delta","delta":{"text":"Stan","type":"text_delta"}}

    2. OpenAI Responses API (flat .delta events):
       {"type":"response.output_text.delta","delta":"Stan"}

    3. Chat Completions API (nested choices):
       {"choices":[{"delta":{"content":"Stan"}}]}

    4. Gemini API (candidates[0].content.parts[0].text):
       {"candidates":[{"content":{"parts":[{"text":"Stan"}]}}]}

    DeepSeek-style models emit thinking tokens in a "reasoning_content" field
    with "content" set to "" — we fall through so the non-empty reasoning text
    is extracted.
    """
    ev_type = obj.get("type")

    # Format 1: Anthropic Messages API — delta.text in a content_block_delta event
    if ev_type == "content_block_delta":
        delta = obj.get("delta")
        if isinstance(delta, dict):
            text = delta.get("text")
            if isinstance(text, str) and text:
                return text

    # Format 2: OpenAI Responses API — top-level "delta" in a ".delta" event
    if isinstance(ev_type, str) and ev_type.endswith(".delta"):
        delta = obj.get("delta")
        if isinstance(delta, str) and delta:
            return delta

    # Format 3: Chat Completions API — choices[0].delta.content
    choices = obj.get("choices")
    if isinstance(choices, list) and choices:
        delta = choices[0].get("delta")
        if isinstance(delta, dict):
            content = delta.get("content")
            if isinstance(content, str) and content:
                return content
            reasoning = delta.get("reasoning_content")
            if isinstance(reasoning, str) and reasoning:
                return reasoning
            reasoning = delta.get("reasoning")
            if isinstance(reasoning, str) and reasoning:
                return reasoning

    # Format 4: Gemini API — candidates[0].content.parts[0].text
    candidates = obj.get("candidates")
    if isinstance(candidates, list) and candidates:
        content = candidates[0].get("content")
        if isinstance(content, dict):
            parts = content.get("parts")
            if isinstance(parts, list) and parts:
                text = parts[0].get("text")
                if isinstance(text, str) and text:
                    return text

    return ""


def assemble_stream_text(chunks: list[bytes]) -> str:
    """Reassemble the model's answer from accumulated raw SSE bytes.

    Joins every chunk, walks the `data:` lines, and concatenates the decoded
    delta text from each frame into the full reply. Returns "" if nothing
    parseable was found (e.g. the abort fired before any JSON frame arrived),
    letting callers fall back to printing the raw stream.
    """
    blob = b"".join(chunks).decode(errors="replace")
    pieces: list[str] = []
    for raw_line in blob.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        # SSE data lines look like "data: {json}". Non-data lines (event:, id:,
        # comments) carry no answer text, so skip them.
        if line.startswith("data:"):
            line = line[len("data:"):].strip()
        if not line or line == "[DONE]":
            continue
        try:
            obj = json.loads(line)
        except (ValueError, TypeError):
            continue
        if isinstance(obj, dict):
            pieces.append(_extract_delta_text(obj))
    return "".join(pieces)
