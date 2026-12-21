# Ollama -> MNEMOS

Ollama has no native MCP client, so use its OpenAI-compatible API with a
tool-aware local model plus the [`mnemos-bridge-openai`](https://gitlab.com/ncz-os/mnemos-bridge-openai) adapter.

## What you need — token, host (<mnemos-host>), relevant port(s)

- Ollama installed and running locally.
- A tool-aware Ollama model such as Llama 3.x, Qwen 2.5+, or Mistral Nemo+.
- Avoid base models without instruct fine-tuning; they generally do not emit
  reliable tool calls.
- Python 3.11+ with the OpenAI SDK.
- MNEMOS MCP HTTP/SSE reachable at `http://<mnemos-host>:5003/sse`.
- A MNEMOS bearer token exported as `MNEMOS_TOKEN`.
- The `mnemos-bridge-openai` adapter.
- Ollama's OpenAI-compatible endpoint reachable at `http://localhost:11434/v1`.
- A private shell environment for the token.

## Configuration snippet — OpenAI SDK against Ollama

Install Ollama, pull a tool-aware instruct model, then point a Python client at
Ollama's OpenAI-compatible API. The bridge adapter lists MNEMOS tools from the
HTTP/SSE endpoint and normalizes tool calls for the client.

The bridge packages are installed from their GitLab repositories at a
fixed commit; they are not published on a package index.

```bash
ollama pull qwen2.5:7b-instruct
python -m pip install openai \
  "mnemos-bridge-core @ git+https://gitlab.com/ncz-os/mnemos-bridge-core.git@e36337f3cd9c92d0abc3db5d44819372da467da2" \
  "mnemos-bridge-openai @ git+https://gitlab.com/ncz-os/mnemos-bridge-openai.git@8553acfd4fced1bbf9b91847a6ba1bb39bcf64b4"
```

```python
import os
from openai import OpenAI
from mnemos_bridge_openai import MnemosOpenAITools

mnemos = MnemosOpenAITools.from_sse(
    url="http://<mnemos-host>:5003/sse",
    headers={"Authorization": f"Bearer {os.environ['MNEMOS_TOKEN']}"},
)

client = OpenAI(base_url="http://localhost:11434/v1", api_key="ollama")
response = client.chat.completions.create(
    model="qwen2.5:7b-instruct",
    messages=[{"role": "user", "content": "Search MNEMOS for Ollama notes."}],
    tools=mnemos.tools(),
    tool_choice="auto",
)
print(mnemos.dispatch_tool_calls(response))
```

The required flow is three steps: install Ollama, point the OpenAI SDK at
`base_url="http://localhost:11434/v1"`, and list MNEMOS tools through the
`mnemos-bridge-openai` adapter.

## Verification — one curl or one tool-list call that proves registration worked

```bash
curl -fsS http://localhost:11434/v1/models
curl -fsS -H "Authorization: Bearer $MNEMOS_TOKEN" http://<mnemos-host>:5003/sse
```

The first command proves the local OpenAI-compatible server is up. The second
authenticated request should open a `text/event-stream` from MNEMOS.

## Common gotchas — 2-4 bullets of real failure modes

- Ollama does not speak MCP directly; use the OpenAI-compatible tool-call path.
- Non-tool base models may ignore `tools` even when the HTTP API accepts the
  request.
- Ollama's tool-call stream format differs from OpenAI's; the
  `mnemos-bridge-openai` adapter normalizes this automatically.
- Keep write tools behind explicit approval in any local automation loop.
