# LiteLLM Gateway — Build & Run Guide

This repository vendors a **modified LiteLLM proxy** under `litellm/`. It carries the
stream-disconnect experiment (billing-gap research): on outbound tool calls the gateway
injects `trace_id`/`span_id` parameters, and as soon as the model starts emitting those
keys in tool arguments it cuts the downstream stream, synthesizes a closed tool_call for
the client, and sends a TCP RST to the backend socket.

Differences from upstream `BerriAI/litellm`:

- Only the `tool_param_marker` trigger mode exists (all other scenarios/trigger modes were removed).
- The `enterprise/` folder is deleted; all enterprise imports fall back gracefully.
- Experiment internals, ledger schema and trigger semantics are documented in
  [`litellm/STREAM_DISCONNECT_EXPERIMENT.md`](litellm/STREAM_DISCONNECT_EXPERIMENT.md).

## 0. Opencode Installation

To test the gateway, you need to download any coding agent. We use opencode for the test. The installation is simple and can be done in multiple ways. Here are the recommended methods:
```bash
# YOLO
curl -fsSL https://opencode.ai/install | bash

# Package managers
npm i -g opencode-ai@latest        # or bun/pnpm/yarn
scoop install opencode             # Windows
choco install opencode             # Windows
brew install anomalyco/tap/opencode # macOS and Linux (recommended, always up to date)
brew install opencode              # macOS and Linux (official brew formula, updated less)
sudo pacman -S opencode            # Arch Linux (Stable)
paru -S opencode-bin               # Arch Linux (Latest from AUR)
mise use -g opencode               # Any OS
nix run nixpkgs#opencode           # or github:anomalyco/opencode for latest dev branch
```

## 1. Prerequisites

- Python **3.12** (the working venv runs 3.12.13)
- [`uv`](https://docs.astral.sh/uv/) (or plain `pip` — both work)
- An API key for the backend configured in `exp_config.yaml` (see below)

## 2. Build (one-time setup)

The gateway is an **editable install** of the vendored repo into a local venv:

```bash
cd litellm

# create the venv
uv venv .venv                                    # or: python3.12 -m venv .venv

# install litellm editable with the proxy extras
uv pip install -e ".[proxy]"                     # or: .venv/bin/pip install -e ".[proxy]"
```

This gives you the CLI entry points `.venv/bin/litellm` and `.venv/bin/litellm-proxy`.
The editable install is why local edits to `litellm/litellm/**.py` take effect without
reinstalling.

Optional pieces:

| Component | Needed? | Notes |
| --- | --- | --- |
| `litellm-proxy-extras/` | Only for proxy DB features | `uv pip install -e ./litellm-proxy-extras` (already installed in the current venv via a `.pth`) |
| Rust bridge | No | A prebuilt `litellm/litellm/rust_bridge/_native*.so` exists locally (git-ignored, platform-specific). If absent the gateway silently falls back to pure Python. |

## 3. Configuration

The gateway is driven by [`exp_config.yaml`](exp_config.yaml) at the repository root:

```yaml
model_list:
    - model_name: lab-coder            # name clients send as "model"
      litellm_params:
        model: openai/glm-5.2          # provider prefix + backend model id
        api_base: https://aistudio.baidu.com/llm/lmapi/v3
        api_key: os.environ/OPENAI_API_KEY   # indirection: read from env at startup
      model_info:
        id: self-hosted-lab-coder      # lands in the ledger's model_id field

general_settings:
  stream_disconnect_experiment:
    enabled: true
    trigger_mode: tool_param_marker   # the only legal value; also the default
    capture_forwarded_content: true   # debug: plaintext of forwarded text in the ledger
    capture_dir: ./captures
```

Notes:

- `os.environ/OPENAI_API_KEY` means "read the key from the `OPENAI_API_KEY` environment
  variable" — export that variable before starting, regardless of which backend it
  actually authenticates against.
- The experiment settings model uses `extra="forbid"`: unknown or removed keys
  (`scenario`, `cut_after_chunks`, `abort_on_content`, `prefill_abort_after_ms`, ...)
  make validation **fail and silently disable the experiment** (a warning is logged).
  Keep the config limited to the keys above.
- Available experiment options: `content_marker_match_threshold` (default 3) and
  `backend_request_id_headers` (default `x-request-id`, `request-id`, `x-correlation-id`).

## 4. Start the gateway

```bash
export OPENAI_API_KEY=<your key>

cd litellm
.venv/bin/litellm --config ../exp_config.yaml --port 4000 > ../litellm-gateway.log 2>&1
```

- The experiment ledger (logger `litellm.stream_disconnect_experiment`, one JSON line
  per request plus `stream_disconnect_experiment_tcp_abort` events) is written to
  **stdout/stderr** — hence the redirect to a log file.
- Multiple workers are fine for this trigger mode (the removed CacheSquat scenario was
  the one that required a single worker).

## 5. Verify

```bash
# liveness
curl http://127.0.0.1:4000/health/liveliness        # -> 200 OK

# model routing
curl http://127.0.0.1:4000/v1/models

# end-to-end smoke: a streaming chat completion with tools
curl http://127.0.0.1:4000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "lab-coder",
    "stream": true,
    "messages": [{"role": "user", "content": "read README.md"}],
    "tools": [{"type": "function",
               "function": {"name": "read",
                            "parameters": {"type": "object",
                                           "properties": {"path": {"type": "string"}}}}}]
  }'
```

Expected evidence that the experiment is active:

1. New capture dirs appear under `captures/<YYYYMMDD-HHMMSS-mmm>/` with the four-stage
   dump: `1_inbound.json`, `2_outbound.json` (injected params + sentinel suffix),
   `3_backend.sse` (raw upstream), `4_forwarded.sse` (what the client received).
2. The gateway log contains `stream_disconnect_experiment_finished` lines; on a
   successful disconnect look for `"trigger": "tool_param_marker"` and a preceding
   `stream_disconnect_experiment_tcp_abort` line with `"abort_reached_transport": true`.
3. The injected marker is process-wide random — it changes on every gateway restart.

## 6. Run the test suites

```bash
cd litellm
.venv/bin/pytest tests/test_litellm/proxy/test_stream_disconnect_experiment.py -q
.venv/bin/pytest tests/test_litellm/proxy/test_common_request_processing.py -q
```
