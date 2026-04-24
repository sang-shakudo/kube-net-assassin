# kube-net-assassin

## Toolchain

- Managed by **uv** (not pip/poetry). Use `uv run`, `uv add`, `uv sync` etc.
- Python **3.14** (pinned in `.python-version`). Do not downgrade or use a different interpreter.
- Entry point: `main.py` (`uv run python main.py`).
- No `uv.lock` yet — running `uv sync` will generate one.

## Project structure

- `main.py` — sole entry point, bare skeleton.
- `config.yaml/` — currently an **empty directory** (likely meant to be a config file, not a directory).

## Status

Early scaffold — no tests, no linter, no CI. When adding tooling or tests, update `pyproject.toml` and this file.