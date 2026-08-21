"""Rapid-reset client.

Module layout (flat):
    payload.py   text payload generation + build_payload()
    result.py    Result dataclass and chunk-printing helpers
    request.py   one_request() driver (abort timers / chunk / content triggers)
    stats.py     Stats + summarize() + fmt_pct()

"""

from __future__ import annotations

import argparse
import asyncio
import os
import statistics
import sys
import time
from datetime import datetime

import httpx

from payload import build_payload, payload_content_bytes
from request import one_request
from result import Result
from stats import fmt_pct, summarize


async def run(args: argparse.Namespace) -> None:
    url = args.base_url.rstrip("/") + "/" + args.path.lstrip("/")
    stream = args.stream

    def _build(seed: int) -> dict:
        return build_payload(
            args.model, seed=seed, max_tokens=args.max_tokens,
            with_text=args.with_text, text_length=args.text_length,
            stream=stream, prompt=args.prompt,
        )

    print(f"[client] url: {url}  stream: {stream}")

    print(f"[client] building baseline payload ... ", end="", flush=True)
    t0 = time.perf_counter()
    shared_payload = await asyncio.to_thread(_build, 1)
    sample_size = payload_content_bytes(shared_payload)
    print(f"done in {(time.perf_counter()-t0)*1000:.0f}ms, "
          f"~{sample_size/1024:.1f} KiB content (unique text per request)")

    sem = asyncio.Semaphore(args.concurrency)
    results: list[Result] = []
    fire_interval = 1.0 / args.rate if args.rate > 0 else 0.0
    started = 0
    in_flight = 0

    log_file = ""
    if args.log_dir:
        os.makedirs(args.log_dir, exist_ok=True)
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_file = os.path.join(args.log_dir, f"responses_{ts}.log")

    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {args.api_key}",
        # "cf-aig-gateway-id": "default"
        # "x-api-key": args.api_key,
        # "OpenAI-Project": "default"
        # "anthropic-version": "2023-06-01"
        # "x-session-affinity": "xxxxx"
    }

    # headers = {
    #     "Content-Type": "application/json",
    #     "X-Api-Key": args.api_key,
    #     "anthropic-version": "2023-06-01"
    # }

    async with httpx.AsyncClient(
        timeout=httpx.Timeout(160.0, connect=10.0),
        limits=httpx.Limits(
            max_connections=max(args.concurrency * 2, 16),
            max_keepalive_connections=args.concurrency,
        ),
    ) as client:
        async def fire(i: int) -> None:
            nonlocal started, in_flight
            async with sem:
                # Fresh text per request so the server's prefix cache can't
                # short-circuit the work. build_payload is cheap (text only),
                # but keep it off the event loop to stay consistent.
                payload = await asyncio.to_thread(_build, i)
                started += 1
                in_flight += 1
                try:
                    await one_request(client, url, payload,
                                      args.abort_after_ms, i, results,
                                      headers=headers,
                                      abort_after_body_ms=args.abort_after_body_ms,
                                      abort_after_chunks=args.abort_after_chunks,
                                      abort_on_content=args.abort_on_content,
                                      print_response=args.print_response,
                                      response_max_bytes=args.response_max_bytes,
                                      log_file=log_file)
                finally:
                    in_flight -= 1

        stop = asyncio.Event()
        start = time.perf_counter()

        async def progress() -> None:
            while not stop.is_set():
                try:
                    await asyncio.wait_for(stop.wait(), timeout=1.0)
                    return
                except asyncio.TimeoutError:
                    pass
                s = summarize(results)
                print(f"[client] elapsed={time.perf_counter()-start:5.1f}s "
                      f"started={started:>4}/{args.total} "
                      f"in_flight={in_flight:>3} "
                      f"completed={s.completed:>4} "
                      f"aborted={s.aborted:>4} "
                      f"errored={s.errored:>3}",
                      flush=True)

        progress_task = asyncio.create_task(progress())
        try:
            tasks: list[asyncio.Task] = []
            for i in range(args.total):
                tasks.append(asyncio.create_task(fire(i)))
                if fire_interval:
                    await asyncio.sleep(fire_interval)
                elif (i & 63) == 63:
                    # In unbounded burst mode, yield occasionally so the
                    # tasks we just created actually get a chance to run.
                    await asyncio.sleep(0)
            await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            stop.set()
            await progress_task
        print(f"[client] all requests done, closing connections...")

    elapsed = time.perf_counter() - start
    s = summarize(results)

    print()
    print(f"[client] total={s.total} completed={s.completed} aborted={s.aborted} errored={s.errored}")
    if s.aborted > 0:
        print(f"[client]   abort breakdown: by-body={s.aborted_by_body} "
              f"by-header={s.aborted_by_header} "
              f"by-chunks={s.aborted_by_chunks} "
              f"by-content={s.aborted_by_content}")
    print(f"[client] wall={elapsed:.1f}s  throughput={s.total/elapsed:.1f} req/s")
    print(f"[client] TTFB:           {fmt_pct(s.ttfb_ms)}")
    print(f"[client] body upload:    {fmt_pct(s.body_upload_ms)}")
    print(f"[client] time-to-abort:  {fmt_pct(s.time_to_abort_ms)}")
    if s.ttfb_ms:
        print(f"[client] median TTFB across non-aborted responses: "
              f"{statistics.median(s.ttfb_ms):.0f}ms")
    if s.errored > 0:
        print()
        print(f"[client] --- error summary (unique errors) ---")
        seen: dict[str, int] = {}
        for r in results:
            if r.error and not r.aborted_at:
                seen[r.error] = seen.get(r.error, 0) + 1
        for msg, count in sorted(seen.items(), key=lambda x: -x[1]):
            print(f"[client]   [{count:>4}x] {msg}")


# ---------- CLI ----------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)

    # ---- API ----------------------------------------------------------
    p.add_argument("--base-url", default="https://api.openai.com",
                   help="API base URL")
    p.add_argument("--path", default="/v1/responses",
                   help="endpoint path appended to --base-url")
    p.add_argument("--model", default="gpt-5")
    p.add_argument("--api-key",
                   default=os.environ.get("API_KEY", ""),
                   help="API key; defaults to env API_KEY")
    p.add_argument("--total", type=int, default=1, help="total requests to send")
    p.add_argument("--concurrency", type=int, default=8, help="in-flight cap")
    p.add_argument("--rate", type=float, default=0.0,
                   help="requests/sec launch rate; 0 = unbounded burst")
    p.add_argument("--max-tokens", type=int, default=2048)
    p.add_argument("--stream", action=argparse.BooleanOptionalAction,
                   default=True,
                   help="ask the server to stream the response (stream:true). "
                        "Use with the chunk/content abort triggers.")

    # ---- Abort triggers -----------------------------------------------
    p.add_argument("--abort-after-ms", type=int, default=-1,
                   help="abort each request N ms after response headers arrive; "
                        "-1 to never abort. 0 = cancel as early as possible "
                        "(but still after the server has accepted the request)")
    p.add_argument("--abort-after-body-ms", type=int, default=-1,
                   help="abort each request N ms after the HTTP body has been "
                        "fully handed to the transport (does NOT wait for "
                        "response headers). -1 disables this timer and keeps "
                        "the original header-based path untouched. >=0 switches "
                        "to a streamed-body path; if --abort-after-ms is also "
                        ">=0, whichever timer fires first wins.")
    p.add_argument("--abort-after-chunks", type=int, default=-1,
                   help="abort each request after receiving N stream chunks; "
                        "the collected chunks are printed before aborting. "
                        "-1 disables. Combines with --abort-after-ms / "
                        "--abort-after-body-ms — first trigger wins.")
    p.add_argument("--abort-on-content", default="",
                   help="abort each request the moment the given substring "
                        "appears anywhere in the streamed response body. "
                        "Empty = disabled. Combines with the timer / chunk "
                        "triggers — first trigger wins.")

    # ---- Debug printing -----------------------------------------------
    p.add_argument("--log-dir", default="logs",
                   help="write raw response bytes to a timestamped log file "
                        "inside this directory. Empty = disabled.")
    p.add_argument("--print-response", action=argparse.BooleanOptionalAction,
                   default=True,
                   help="print the server response (or 'no bytes received' if "
                        "the abort fired before any bytes arrived) for each "
                        "request. Helpful for debugging early aborts.")
    p.add_argument("--response-max-bytes", type=int, default=-1,
                   help="truncate the printed response to this many bytes; "
                        "-1 to print everything")

    # ---- Payload ------------------------------------------------------
    p.add_argument("--with-text", action=argparse.BooleanOptionalAction,
                   default=True, help="include a random text block")
    p.add_argument("--text-length", type=int, default=32,
                   help="characters of random text when --with-text is on")
    p.add_argument("--prompt", default="",
                   help="send this exact prompt instead of random text. Pairs "
                        "with --abort-on-content: craft a prompt that makes the "
                        "model emit a known sentinel string mid-answer, then "
                        "abort the instant it appears. Empty = random text.")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        sys.exit(130)


if __name__ == "__main__":
    main()
