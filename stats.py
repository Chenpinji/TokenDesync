"""Aggregate statistics across a batch of Result records."""

from __future__ import annotations

from dataclasses import dataclass, field

from result import Result


@dataclass
class Stats:
    total: int = 0
    aborted: int = 0
    aborted_by_body: int = 0
    aborted_by_header: int = 0
    aborted_by_chunks: int = 0
    aborted_by_content: int = 0
    completed: int = 0
    errored: int = 0
    ttfb_ms: list[float] = field(default_factory=list)
    body_upload_ms: list[float] = field(default_factory=list)
    time_to_abort_ms: list[float] = field(default_factory=list)


def summarize(results: list[Result]) -> Stats:
    s = Stats(total=len(results))
    for r in results:
        if r.error and not r.aborted_at:
            s.errored += 1
        elif r.aborted_at is not None:
            s.aborted += 1
            s.time_to_abort_ms.append((r.aborted_at - r.submitted_at) * 1000)
            if r.abort_reason == "body":
                s.aborted_by_body += 1
            elif r.abort_reason == "header":
                s.aborted_by_header += 1
            elif r.abort_reason == "chunks":
                s.aborted_by_chunks += 1
            elif r.abort_reason == "content":
                s.aborted_by_content += 1
        elif r.finished_at is not None:
            s.completed += 1
        if r.first_byte_at is not None:
            s.ttfb_ms.append((r.first_byte_at - r.submitted_at) * 1000)
        if r.body_done_at is not None:
            s.body_upload_ms.append((r.body_done_at - r.submitted_at) * 1000)
    return s


def fmt_pct(vs: list[float]) -> str:
    if not vs:
        return "n/a"
    vs = sorted(vs)
    def pct(p: float) -> float:
        return vs[min(len(vs) - 1, int(p * len(vs)))]
    return f"p50={pct(0.5):.0f}ms p90={pct(0.9):.0f}ms p99={pct(0.99):.0f}ms max={vs[-1]:.0f}ms"
