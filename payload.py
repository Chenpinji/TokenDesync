from __future__ import annotations

import random
import string


def _make_text(length: int, seed: int) -> str:
    # SystemRandom (os.urandom-backed) so text is non-deterministic across
    # runs and requests — a seeded PRNG produced identical text per index,
    # which the server's prefix cache hit every time.
    rng = random.SystemRandom()
    alphabet = string.ascii_letters + string.digits + " "
    return "".join(rng.choice(alphabet) for _ in range(length))


def build_payload(
    model: str,
    seed: int,
    max_tokens: int,
    with_text: bool,
    text_length: int,
    stream: bool = True,
    prompt: str = "",
) -> dict:
    
    if prompt:
        text = prompt
    elif with_text:
        text = _make_text(text_length, seed)
    else:
        text = ""

    # content = [{"type": "input_text", "text": text}] if text else []
    return {
        "model": model,
        "stream": stream,
        # "stream_options":{"include_usage": True},
        "messages": [{"role": "user","content": text}],
        # "contents": [{"role": "user","parts": [{"text":text}]}]
        "provider": {"only": ["alibaba"]}
        # "messages": [{"role": "user", "content": [{"type": "text", "text": text, "cache_control": {"type": "ephemeral"}}]}],
        # "max_tokens": 4096
    }
    # return {
    #     "max_tokens": 4096,
    #     "model": model,
    #     "stream": stream,
    #     "cache_control": {"type": "ephemeral"},
    #     "messages": [{"content": text, "role": "user"}]
    # }

    # Gemeni
    # return {
    # "contents": [
    #   {
    #     "parts": [
    #       {
    #         "text": text
    #       }
    #     ]
    #   }
    # ]
    # }


def payload_content_bytes(p: dict) -> int:
    """Approx. size of the user content in a payload (for reporting only)."""
    n = 0
    for msg in p.get("input", []):
        for c in msg.get("content", []):
            if isinstance(c, dict) and isinstance(c.get("text"), str):
                n += len(c["text"])
    return n
