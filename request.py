"""Single-request driver: handles the two abort paths and chunk-limit abort.

Two paths are kept side-by-side on purpose:

* abort_after_body_ms < 0 -> the original header-timer path. Untouched so
  existing experiments stay reproducible.
* abort_after_body_ms >= 0 -> body-timed path. The body is streamed via
  an async generator so we know precisely when the last byte was handed
  to httpx; from that moment abort_after_body_ms starts counting.

abort_after_chunks works on both paths and races against the timers.
"""

from __future__ import annotations

import asyncio
import json
import time

import httpx

from result import (
    Result,
    _ChunkLimitReached,
    _StreamContentMatcher,
    _ContentMatchReached,
    _StreamTextPrinter,
    _print_chunks,
    _printed_errors,
    assemble_stream_text,
)


async def one_request(
    client: httpx.AsyncClient,
    url: str,
    payload: dict,
    abort_after_ms: int,
    req_id: int,
    result_sink: list[Result],
    headers: dict | None = None,
    abort_after_body_ms: int = -1,
    abort_after_chunks: int = -1,
    abort_on_content: str = "",
    print_response: bool = False,
    response_max_bytes: int = 4096,
    log_file: str = "",
) -> None:
    r = Result(req_id=req_id, submitted_at=time.perf_counter())

    # Watches the streamed answer for a sentinel substring and trips an abort
    # the instant it appears. Matches the DECODED answer text (assembled from
    # the SSE deltas), not the raw bytes — the raw stream interleaves JSON/SSE
    # framing between tokens, so a marker only appears contiguously in the late
    # aggregate event, which would delay the abort to end-of-stream. Disabled
    # (target == "") unless the caller passed a non-empty abort_on_content.
    # Works on both the header-timed and body-timed paths, racing against the
    # timers / chunk limit — first wins.
    content_matcher = _StreamContentMatcher(abort_on_content)
    text_printer = _StreamTextPrinter(req_id)

    # Accumulates every chunk we receive so we can dump the server's
    # response at the end. Kept separate from the chunks-limit collector
    # because that one stops at N chunks while this one wants everything
    # that arrived before the abort/finish.
    response_buf: list[bytes] = []
    response_printed = False  # set by the chunks-limit path so we don't double-print

    def _emit_response(label: str) -> None:
        """Print what the server actually sent before the request ended.

        Helps disambiguate 'aborted too early to receive anything' vs
        'server replied but we cut it short'.
        """
        text_printer.finish()
        if not print_response or response_printed:
            return
        total = sum(len(c) for c in response_buf)
        if total == 0:
            print(f"[client] req #{req_id} {label}: "
                  f"(no bytes received from server before this point)",
                  flush=True)
            return
        # Prefer the assembled answer: parse the SSE deltas and join them into
        # the actual reply text. This is printed in full (no byte cap) so you
        # see everything the model emitted up to the abort/finish. If nothing
        # parseable was found, fall back to dumping the raw stream (truncated
        # to --response-max-bytes as before).
        answer = assemble_stream_text(response_buf)
        if answer:
            print(f"[client] req #{req_id} {label}: "
                  f"{r.chunks_received} chunk(s), {total}B, "
                  f"assembled answer ({len(answer)} chars):",
                  flush=True)
            for line in answer.splitlines() or [answer]:
                print(f"[client]   | {line}", flush=True)
            return
        # No text could be extracted — fall back to raw stream
        blob = b"".join(response_buf)
        truncated = ""
        if response_max_bytes >= 0 and len(blob) > response_max_bytes:
            blob = blob[:response_max_bytes]
            truncated = f" [truncated to {response_max_bytes}B]"
        text = blob.decode(errors="replace")
        print(f"[client] req #{req_id} {label}: "
              f"{r.chunks_received} chunk(s), {total}B{truncated} (raw stream)",
              flush=True)
        for line in text.splitlines():
            print(f"[client]   | {line}", flush=True)

    def _log_raw_response() -> None:
        """Append raw response bytes to the log file (if configured)."""
        if not log_file:
            return
        total = sum(len(c) for c in response_buf)
        if total == 0:
            return
        blob = b"".join(response_buf)
        try:
            with open(log_file, "ab") as f:
                f.write(f"\n{'='*80}\n".encode())
                f.write(f"[req #{req_id}] chunks={r.chunks_received} "
                        f"bytes={total} abort_reason={r.abort_reason} "
                        f"error={r.error}\n".encode())
                f.write(blob)
                f.write(b"\n")
        except OSError as e:
            print(f"[client] WARNING req #{req_id}: failed to write log: {e}",
                  flush=True)

    # Fast path: original behavior. Timer starts after response headers
    # arrive. Untouched so existing experiments stay reproducible.
    if abort_after_body_ms < 0:
        try:
            async with client.stream("POST", url, json=payload, headers=headers) as resp:
                if resp.status_code != 200:
                    body = ""
                    try:
                        body = (await resp.aread()).decode(errors="replace")[:500]
                    except Exception:
                        pass
                    r.error = f"HTTP {resp.status_code}: {body}"
                    if r.error not in _printed_errors:
                        _printed_errors.add(r.error)
                        print(f"[client] ERROR (req #{req_id}): {r.error}", flush=True)
                    r.finished_at = time.perf_counter()
                    _log_raw_response()
                    return

                async def _read_stream() -> None:
                    nonlocal response_printed
                    collected: list[bytes] = []
                    async for chunk in resp.aiter_bytes():
                        if r.first_byte_at is None:
                            r.first_byte_at = time.perf_counter()
                        r.bytes_received += len(chunk)
                        r.chunks_received += 1
                        response_buf.append(chunk)
                        text_printer.feed(chunk)
                        if content_matcher.feed(chunk):
                            raise _ContentMatchReached
                        if abort_after_chunks >= 0:
                            collected.append(chunk)
                            if r.chunks_received >= abort_after_chunks:
                                _print_chunks(req_id, collected)
                                response_printed = True
                                raise _ChunkLimitReached

                if abort_after_ms < 0:
                    try:
                        await _read_stream()
                        r.finished_at = time.perf_counter()
                        _emit_response("completed response")
                    except _ChunkLimitReached:
                        r.aborted_at = time.perf_counter()
                        r.abort_reason = "chunks"
                        print(f"[client] req #{req_id} aborted by CHUNKS limit "
                              f"after {r.chunks_received} chunks "
                              f"(+{(r.aborted_at - r.submitted_at)*1000:.0f}ms)",
                              flush=True)
                    except _ContentMatchReached:
                        r.aborted_at = time.perf_counter()
                        r.abort_reason = "content"
                        print(f"[client] req #{req_id} aborted by CONTENT match "
                              f"after {r.chunks_received} chunks "
                              f"(+{(r.aborted_at - r.submitted_at)*1000:.0f}ms)",
                              flush=True)
                        _emit_response("partial response at abort")
                else:
                    try:
                        await asyncio.wait_for(_read_stream(), abort_after_ms / 1000)
                        r.finished_at = time.perf_counter()
                        _emit_response("completed response")
                    except _ChunkLimitReached:
                        r.aborted_at = time.perf_counter()
                        r.abort_reason = "chunks"
                        print(f"[client] req #{req_id} aborted by CHUNKS limit "
                              f"after {r.chunks_received} chunks "
                              f"(+{(r.aborted_at - r.submitted_at)*1000:.0f}ms)",
                              flush=True)
                    except _ContentMatchReached:
                        r.aborted_at = time.perf_counter()
                        r.abort_reason = "content"
                        print(f"[client] req #{req_id} aborted by CONTENT match "
                              f"after {r.chunks_received} chunks "
                              f"(+{(r.aborted_at - r.submitted_at)*1000:.0f}ms)",
                              flush=True)
                        _emit_response("partial response at abort")
                    except asyncio.TimeoutError:
                        r.aborted_at = time.perf_counter()
                        r.abort_reason = "header"
                        print(f"[client] req #{req_id} aborted by HEADER timer "
                              f"(+{(r.aborted_at - r.submitted_at)*1000:.0f}ms)",
                              flush=True)
                        _emit_response("partial response at abort")
                        # Leaving the async with block calls resp.aclose(),
                        # which is what makes vLLM observe the client abort.
        except asyncio.CancelledError:
            raise
        except Exception as e:
            r.error = f"{type(e).__name__}: {e}"
            if r.finished_at is None and r.aborted_at is None:
                r.finished_at = time.perf_counter()
        finally:
            _log_raw_response()
            result_sink.append(r)
        return

    # Body-timed path: stream the body through an async generator so we
    # know precisely when the last byte was handed to httpx. body_done_at
    # is captured at that moment. From then on, abort_after_body_ms starts
    # counting; if abort_after_ms >= 0 it ALSO runs (from header arrival),
    # and whichever fires first wins.
    body_bytes = json.dumps(payload).encode()
    body_done = asyncio.Event()

    async def _body_gen():
        yield body_bytes
        r.body_done_at = time.perf_counter()
        body_done.set()

    req_headers = {
        **(headers or {}),
        "Content-Type": "application/json",
        # Must be explicit — without Content-Length httpx uses chunked
        # transfer-encoding, which some LLM gateways reject.
        "Content-Length": str(len(body_bytes)),
    }

    async def _drive() -> None:
        nonlocal response_printed
        async with client.stream("POST", url, content=_body_gen(),
                                 headers=req_headers) as resp:
            if resp.status_code != 200:
                body = ""
                try:
                    body = (await resp.aread()).decode(errors="replace")[:500]
                except Exception:
                    pass
                r.error = f"HTTP {resp.status_code}: {body}"
                if r.error not in _printed_errors:
                    _printed_errors.add(r.error)
                    print(f"[client] ERROR (req #{req_id}): {r.error}", flush=True)
                r.finished_at = time.perf_counter()
                return

            collected: list[bytes] = []
            async for chunk in resp.aiter_bytes():
                if r.first_byte_at is None:
                    r.first_byte_at = time.perf_counter()
                r.bytes_received += len(chunk)
                r.chunks_received += 1
                response_buf.append(chunk)
                text_printer.feed(chunk)
                if content_matcher.feed(chunk):
                    raise _ContentMatchReached
                if abort_after_chunks >= 0:
                    collected.append(chunk)
                    if r.chunks_received >= abort_after_chunks:
                        _print_chunks(req_id, collected)
                        response_printed = True
                        raise _ChunkLimitReached
            r.finished_at = time.perf_counter()

    drive_task = asyncio.create_task(_drive())

    async def _body_timer() -> None:
        await body_done.wait()
        await asyncio.sleep(abort_after_body_ms / 1000)

    async def _header_timer() -> None:
        # Mirror the original behavior: wait until first byte (which means
        # headers + first SSE frame arrived), then count abort_after_ms.
        # If abort_after_ms < 0 this coroutine just sleeps forever.
        if abort_after_ms < 0:
            await asyncio.Event().wait()
            return
        while r.first_byte_at is None:
            await asyncio.sleep(0.005)
            if drive_task.done():
                return
        await asyncio.sleep(abort_after_ms / 1000)

    body_timer = asyncio.create_task(_body_timer())
    header_timer = asyncio.create_task(_header_timer())

    try:
        done, _pending = await asyncio.wait(
            {drive_task, body_timer, header_timer},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if drive_task in done:
            # Request finished naturally (success or HTTP error), or hit
            # the chunk-count limit (drive raised _ChunkLimitReached).
            try:
                drive_task.result()
                _emit_response("completed response")
            except asyncio.CancelledError:
                raise
            except _ChunkLimitReached:
                r.aborted_at = time.perf_counter()
                r.abort_reason = "chunks"
                print(f"[client] req #{req_id} aborted by CHUNKS limit "
                      f"after {r.chunks_received} chunks "
                      f"(+{(r.aborted_at - r.submitted_at)*1000:.0f}ms)",
                      flush=True)
            except _ContentMatchReached:
                r.aborted_at = time.perf_counter()
                r.abort_reason = "content"
                print(f"[client] req #{req_id} aborted by CONTENT match "
                      f"after {r.chunks_received} chunks "
                      f"(+{(r.aborted_at - r.submitted_at)*1000:.0f}ms)",
                      flush=True)
                _emit_response("partial response at abort")
            except Exception as e:
                r.error = f"{type(e).__name__}: {e}"
                if r.finished_at is None and r.aborted_at is None:
                    r.finished_at = time.perf_counter()
        else:
            # A timer fired first → trigger abort. Identify which one,
            # since both can be armed simultaneously.
            r.aborted_at = time.perf_counter()
            if body_timer in done:
                r.abort_reason = "body"
            elif header_timer in done:
                r.abort_reason = "header"
            since_submit = (r.aborted_at - r.submitted_at) * 1000
            extra = ""
            if r.abort_reason == "body" and r.body_done_at is not None:
                extra = (f", {(r.aborted_at - r.body_done_at)*1000:.0f}ms "
                         f"after body upload finished")
            elif r.abort_reason == "header" and r.first_byte_at is not None:
                extra = (f", {(r.aborted_at - r.first_byte_at)*1000:.0f}ms "
                         f"after first byte")
            print(f"[client] req #{req_id} aborted by "
                  f"{(r.abort_reason or 'unknown').upper()} timer "
                  f"(+{since_submit:.0f}ms{extra})",
                  flush=True)
            _emit_response("partial response at abort")
            drive_task.cancel()
            try:
                await drive_task
            except (asyncio.CancelledError, Exception):
                pass
    except asyncio.CancelledError:
        drive_task.cancel()
        raise
    finally:
        for t in (body_timer, header_timer):
            t.cancel()
        _log_raw_response()
        result_sink.append(r)
