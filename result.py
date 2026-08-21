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
    """Incrementally parses raw chunks and prints decoded delta text in
    real time as the model generates it.

    Handles two streaming formats:
    1. SSE (data: {...}\\n lines)  — Anthropic / OpenAI / Chat Completions
    2. Gemini JSON array ([{...}, ...])  — multi-line objects, no data: prefix
    """

    def __init__(self, req_id: int) -> None:
        self._req_id = req_id
        self._started = False
        # SSE path
        self._pending = b""
        # Gemini path
        self._gemini_buf = ""
        self._gemini_seen = 0

    def _emit(self, text: str) -> None:
        if not self._started:
            print(f"[client] req #{self._req_id} stream: ", end="", flush=True)
            self._started = True
        print(text, end="", flush=True)

    def feed(self, chunk: bytes) -> None:
        # --- SSE path ---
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
            if text:
                self._emit(text)

        # --- Gemini path (fallback) ---
        self._gemini_buf += chunk.decode(errors="replace")
        objects = _extract_gemini_objects(self._gemini_buf)
        for obj in objects[self._gemini_seen:]:
            text = _extract_delta_text(obj)
            if text:
                self._emit(text)
        self._gemini_seen = len(objects)

    def finish(self) -> None:
        if self._started:
            print(flush=True)


class _StreamContentMatcher:
    """Detects a target substring in the *decoded answer text* of a stream,
    incrementally, as the answer is generated.

    Handles two streaming formats:
    1. SSE (data: {...}\\n lines)  — Anthropic / OpenAI / Chat Completions
    2. Gemini JSON array ([{...}, ...])  — multi-line objects, no data: prefix

    feed() is called once per received chunk. Returns True the moment the
    target appears in the assembled answer text.
    """

    def __init__(self, target: str) -> None:
        self.target = target
        self._tail = ""       # decoded-text carry-over to catch cross-delta hits
        # SSE path
        self._pending = b""
        # Gemini path
        self._gemini_buf = ""
        self._gemini_seen = 0

    def feed(self, chunk: bytes) -> bool:
        if not self.target:
            return False

        # --- SSE path ---
        parts = (self._pending + chunk).split(b"\n")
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

        # --- Gemini path (fallback) ---
        self._gemini_buf += chunk.decode(errors="replace")
        objects = _extract_gemini_objects(self._gemini_buf)
        for obj in objects[self._gemini_seen:]:
            text = _extract_delta_text(obj)
            if not text:
                continue
            combined = self._tail + text
            if self.target in combined:
                return True
            self._tail = combined[-keep:] if keep > 0 else ""
        self._gemini_seen = len(objects)

        return False


def _extract_gemini_objects(data: str) -> list[dict]:
    """Extract complete JSON objects from a Gemini-style streaming JSON array.

    Gemini streams responses as a growing JSON array: [{"candidates":[...]}, ...].
    Each object spans multiple lines.  This function tracks bracket depth and
    returns every fully-received top-level dict.
    """
    objects: list[dict] = []
    depth = 0          # overall bracket nesting: 0=outside, 1=inside [...], 2+=inside {...}
    in_string = False
    escape = False
    obj_start = -1

    for i, ch in enumerate(data):
        if escape:
            escape = False
            continue
        if ch == "\\" and in_string:
            escape = True
            continue
        if ch == '"':
            in_string = not in_string
            continue
        if in_string:
            continue

        if ch in "{[":
            if ch == "{" and depth == 1:
                obj_start = i
            depth += 1
        elif ch in "}]":
            depth -= 1
            if ch == "}" and depth == 1 and obj_start >= 0:
                obj_str = data[obj_start:i + 1]
                try:
                    obj = json.loads(obj_str)
                    if isinstance(obj, dict):
                        objects.append(obj)
                except (ValueError, TypeError):
                    pass
                obj_start = -1

    return objects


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

    Tries two formats in order:
    1. Gemini streaming JSON array: [{"candidates":[...]}, ...]
    2. SSE (Anthropic / OpenAI / Chat Completions)

    Returns "" if nothing parseable was found.
    """
    blob = b"".join(chunks).decode(errors="replace")

    # Format 1: Gemini streaming JSON array
    stripped = blob.strip()
    if stripped.startswith("["):
        try:
            arr = json.loads(stripped)
        except (ValueError, TypeError):
            arr = None
        if isinstance(arr, list):
            pieces: list[str] = []
            for obj in arr:
                if isinstance(obj, dict):
                    t = _extract_delta_text(obj)
                    if t:
                        pieces.append(t)
            return "".join(pieces)

    # Format 2: SSE line parsing
    pieces: list[str] = []
    for raw_line in blob.splitlines():
        line = raw_line.strip()
        if not line:
            continue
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
