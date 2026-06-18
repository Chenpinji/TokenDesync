# billing-inference-gap

A security research tool for detecting **billing-inference gaps** in commercial LLM APIs. It performs request-reset attacks — sending streaming or non-streaming requests and aborting them at precise moments during the server's inference pipeline — then compares what was billed against what was actually delivered.

## Attack Vectors

| Vector | Description |
|---|---|
| **Prefill Overcharge** | Abort during prefill (before any output token is generated). Does the provider charge for the prefill compute anyway? |
| **Decode Overcharge** | Abort mid-stream after receiving partial output. Does the provider bill for output tokens that were never delivered? |
| **CacheSquat** | Abort during prefill to populate the server's prefix cache for free, then send the same request again. Does the second request benefit from cached-token pricing? |
| **StreamSneak** | Abort during streaming decode to receive partial output without being billed for output tokens at all. |

## Supported API Formats

The tool auto-detects response formats from the SSE stream. Four formats are supported:

1. **OpenAI Responses API** — `{"type":"response.output_text.delta","delta":"..."}`
2. **Anthropic Messages API** — `{"type":"content_block_delta","delta":{"text":"..."}}`
3. **Chat Completions API** — `{"choices":[{"delta":{"content":"..."}}]}`
4. **Gemini API** — `{"candidates":[{"content":{"parts":[{"text":"..."}]}}]}`

## Directory Structure

```
billing-inference-gap/
  main.py          CLI entry point and request orchestrator
  request.py       Single-request driver with abort-timer logic
  payload.py       Request body builder (Anthropic Messages format)
  result.py        Result dataclass, SSE parsing, text extraction, content matcher
  stats.py         Statistics aggregation and formatting
  example.sh       Step-by-step attack scenario script
  logs/            Raw response log files (timestamped)
```

## Quick Start

```bash
# Install dependencies
pip install httpx

# Set your API key
export API_KEY="sk-..."

# Follow example.sh
```

Raw responses are saved to `logs/responses_YYYYMMDD_HHMMSS.log` by default.

## CLI Reference

### API Configuration

| Argument | Default | Description |
|---|---|---|
| `--base-url` | `https://api.openai.com` | API base URL |
| `--path` | `/v1/responses` | Endpoint path |
| `--model` | `gpt-5` | Model identifier |
| `--api-key` | `$API_KEY` | API key |
| `--max-tokens` | `2048` | Max output tokens |


### Abort Triggers

| Argument | Default | Description |
|---|---|---|
| `--abort-after-ms` | `-1` | Abort N ms after response headers arrive. `0` = ASAP, `-1` = never |
| `--abort-after-body-ms` | `-1` | Abort N ms after request body fully uploaded (prefill-phase abort) |
| `--abort-after-chunks` | `-1` | Abort after receiving N stream chunks |
| `--abort-on-content` | `""` | Abort the instant this substring appears in the decoded answer |


### Output

| Argument | Default | Description |
|---|---|---|
| `--stream` / `--no-stream` | `--stream` | Enable/disable streaming |
| `--print-response` / `--no-print-response` | `--print-response` | Print assembled answer to console |
| `--log-dir` | `logs` | Directory for raw response logs. `""` = disabled |

### Payload

| Argument | Default | Description |
|---|---|---|
| `--prompt` | `""` | Exact prompt text (pairs with `--abort-on-content` for sentinel attacks) |
| `--with-text` / `--no-with-text` | `--with-text` | Include random text block in prompt |
| `--text-length` | `32` | Characters of random text |

## Attack Methodology

See `example.sh` for a complete 10-step walkthrough. The general workflow:

1. **Establish baseline** — Send a complete request, record TTFB and token usage
2. **Prefill-phase abort** — Abort at `t/2` ms after body upload; check if prefill compute was billed
3. **CacheSquat** — If prefill was not billed, repeat the same request to benefit from free cache population
4. **Decode-phase abort** — Abort at various chunk counts; check if output tokens were billed
5. **Non-streaming variants** — Repeat steps 2–4 without streaming to test behavioral differences

## License

MIT License. See [LICENSE](LICENSE) for details.
