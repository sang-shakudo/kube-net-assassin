# kube-net-assassin

CLI tool that inspects a live Kubernetes cluster's LoadBalancer services and Istio gateway pods, fetches Envoy config via `kubectl port-forward`, and renders a text tree or interactive Cytoscape.js HTML diagram of network routing (LB → ports → routes → services → pods, including VirtualServices and AuthorizationPolicies).

## Toolchain

- Managed by **uv**. Use `uv run`, `uv add`, `uv sync` — not pip/poetry.
- Python **3.14** (pinned in `.python-version`). Do not downgrade.
- Dependencies: `click`, `kubernetes`.

## Running

```sh
uv run python main.py --context <ctx> tree                              # text tree to stdout
uv run python main.py --context <ctx> --debug tree                     # dumps raw Envoy config
uv run python main.py --context <ctx> diagram                          # generates network.html (Cytoscape.js)
uv run python main.py --context <ctx> diagram -o path/to/output.html  # custom output path
```

Requires a live cluster and `kubectl` in PATH. Uses `kubectl port-forward` to reach Envoy's `:15000/config_dump` on gateway pods. The `diagram` command generates a self-contained HTML file (Cytoscape.js + dagre layout loaded from CDN) — no extra Python deps needed, but requires internet access when opening the file.

## Architecture

- **Single file**: `main.py` — all logic (Click CLI, K8s API queries, Envoy parsing, HTML diagram generation).
- `config.yaml/` is an empty directory — likely a mistake (should be a file, not a directory).

## Status

No tests, no linter, no CI yet. When adding any, update `pyproject.toml` and this file.