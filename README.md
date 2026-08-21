> **TokenDesync: Demystifying and Exploiting Token Accounting Desynchronization in Commercial LLM APIs** 

## Overview

Commercial LLM APIs adopt a pay-as-you-go pricing model, charging users based on the number of tokens consumed by each request. TokenDesync occurs when the number of tokens processed by inference diverges from the number of tokens recorded for billing, leading to both under-billing and over-billing risks. A simple client-side connection reset issued at carefully chosen points in the request lifecycle is sufficient to trigger it.

This tool implements the black-box detection methodology described in the paper: it sends streaming or non-streaming requests and performs controlled connection resets at different inference stages, then compares what was billed against what was actually delivered. 

## Attacks

| Attack | TokenDesync Location | Exploited Property | Impact |
|---|---|---|---|
| **StreamSneak** | Decode accounting | Streaming response | Obtain LLM responses without paying |
| **CacheSquat** | Prefill accounting | Prefix cache | Warm prefix cache for discounted future inference |
| **RouterBleed** | Router accounting | Routing-based serving | Financial loss of LLM routing platform |

### StreamSneak

Exploits decode-phase under-billing. The attacker crafts a prompt that instructs the model to output the desired answer first, followed by a unique sentinel string and filler content. The client monitors the stream and resets the connection the instant the sentinel appears -- the answer has been received but token accounting has not yet been finalized.

### CacheSquat

Exploits prefill-phase under-billing. The attacker submits a request and resets the connection before token accounting is finalized. If the server completed prefill before processing the interruption, the KV cache is still inserted into the prefix cache despite incurring no charge. A subsequent identical request then benefits from cached-token pricing.

### RouterBleed

Exploits cross-provider desynchronization in routing-based LLM services. The attacker terminates requests after the router has forwarded them to upstream providers. The router waives the user's charge, but the upstream provider still bills the router for the completed or partially completed inference.

## Detection Methodology

The tool implements the four-step black-box testing procedure from the paper:

1. **Profile inference progress** -- Send complete streaming requests to measure the time-to-first-chunk (`t`), total completion time (`t_end`), and number of returned chunks (`k`).
2. **Prefill-phase test** -- Reset the connection at `t/2` after body upload (`--abort-after-body-ms`), targeting the prefill stage.
3. **Decode-phase test** -- Reset the connection after receiving `k/4`, `k/2`, or `3k/4` chunks (`--abort-after-chunks`), targeting early, middle, and late decoding stages.
4. **Analyze billing** -- Compare the charged tokens against expected inference progress to classify the accounting behavior.

### Accounting Behavior Classification

| Behavior | Description |
|---|---|
| Prefill Under-billing | Request interrupted during prefill; no charge incurred |
| Prefill Over-billing | Request interrupted during prefill; full request charged including ungenerated output tokens |
| Decode Under-billing | Request interrupted during decode; generated output tokens not fully charged |
| Decode Over-billing | Request interrupted during decode; full output-token budget charged |
| Consistent Accounting | Billing remains synchronized with inference progress |

## Supported API Formats

The tool auto-detects response formats from the SSE stream:

| Format | Example Event |
|---|---|
| OpenAI Responses API | `{"type":"response.output_text.delta","delta":"..."}` |
| Anthropic Messages API | `{"type":"content_block_delta","delta":{"text":"..."}}` |
| Chat Completions API | `{"choices":[{"delta":{"content":"..."}}]}` |
| Gemini API | `{"candidates":[{"content":{"parts":[{"text":"..."}]}}]}` |

## Project Structure

```
TokenDesync/
  main.py      CLI entry point and request orchestrator
  request.py   Single-request driver with controlled connection reset logic
  payload.py   Request body builder (supports multiple API formats)
  result.py    Result dataclass, SSE parsing, text extraction, sentinel matcher
  stats.py     Statistics aggregation and formatting
  logs/        Raw response log files (timestamped)
```

## Quick Start

```bash
# Install dependencies
pip install httpx

# Set your API key
export API_KEY="sk-..."

# Step 1: Profile -- send a complete request to measure TTFB and chunk count
python main.py --base-url https://api.example.com --path /v1/chat/completions \
    --model <model> --text-length 4096

# Step 2: Prefill-phase test -- abort at t/2 ms after body upload
python main.py --base-url https://api.example.com --path /v1/chat/completions \
    --model <model> --text-length 4096 --abort-after-body-ms <t/2>

# Step 3: Decode-phase test -- abort after k/2 chunks
python main.py --base-url https://api.example.com --path /v1/chat/completions \
    --model <model> --text-length 4096 --abort-after-chunks <k/2>

# Step 4: StreamSneak -- abort on sentinel string
python main.py --base-url https://api.example.com --path /v1/chat/completions \
    --model <model> --prompt "Write a quicksort algorithm, then output <sentinel>, and finally tell me a fairy tale." \
    --abort-on-content "<sentinel>"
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
| `--total` | `1` | Total requests to send |
| `--concurrency` | `8` | In-flight request cap |
| `--rate` | `0.0` | Requests/sec launch rate (0 = unbounded burst) |

### Connection Reset Triggers

These arguments control when the client performs a controlled connection reset to test TokenDesync behavior at different inference stages.

| Argument | Default | Description |
|---|---|---|
| `--abort-after-ms` | `-1` | Reset N ms after response headers arrive. For decode-phase timing. `-1` = disabled |
| `--abort-after-body-ms` | `-1` | Reset N ms after request body fully uploaded. For prefill-phase testing (reset at `t/2`). `-1` = disabled |
| `--abort-after-chunks` | `-1` | Reset after receiving N stream chunks. For decode-phase testing at `k/4`, `k/2`, `3k/4`. `-1` = disabled |
| `--abort-on-content` | `""` | Reset the instant this sentinel substring appears in the decoded answer. For StreamSneak attack. `""` = disabled |

### Streaming & Output

| Argument | Default | Description |
|---|---|---|
| `--stream` / `--no-stream` | `--stream` | Enable/disable streaming mode |
| `--print-response` / `--no-print-response` | `--print-response` | Print assembled answer to console |
| `--log-dir` | `logs` | Directory for raw response logs (`""` = disabled) |
| `--response-max-bytes` | `-1` | Truncate printed response to N bytes (`-1` = no limit) |

### Payload Construction

| Argument | Default | Description |
|---|---|---|
| `--prompt` | `""` | Exact prompt text. For StreamSneak, craft a prompt with a sentinel string |
| `--with-text` / `--no-with-text` | `--with-text` | Include random text block in prompt (to extend prefill duration) |
| `--text-length` | `32` | Characters of random text (use 4096+ for prefill-phase testing) |
