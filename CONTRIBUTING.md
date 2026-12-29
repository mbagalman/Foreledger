# Contributing to Foreledger

For library usage, start with the [quick start](docs/quickstart.md).
For repository work, read the [project rules](https://github.com/mbagalman/Foreledger/blob/main/AGENTS.md)
and [internal documentation index](https://github.com/mbagalman/Foreledger/blob/main/docs/internal/README.md).
The index covers the architecture, decision records, historical planning
documents and rollout phases.

## Local setup

Use Python 3.11 or later in an activated virtual environment. From the
repository root, run

```bash
python -m pip install -e ".[dev]"
python -m pytest
python -m ruff check .
python -m ruff format --check .
python -m mypy src
```

The full suite includes the warehouse portability guard, atomicity,
reconciliation and model comparison checks.

## Documentation checks

```bash
python scripts/check_doc_links.py
python scripts/check_quickstart_doc.py
python examples/quickstart.py
```

The README also supplies the PyPI description. Use absolute GitHub links
there and relative links between guides. Keep the README’s single Python
example and expected output in sync. The example runs twice to check
replay. The quick-start blocks run in order in one temporary directory.

Keep user tasks, API contracts and recovery advice in `docs/`. Keep
design rationale, implementation notes, CI details and plans in
`docs/internal/`. Public docstrings should explain observable behavior.
When changing the API, update the [reference](docs/api-reference.md)
and relevant examples in the same change.
