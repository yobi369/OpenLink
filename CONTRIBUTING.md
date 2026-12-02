# Contributing

## Development environment

- Python 3.11 or newer.
- Git.
- Recommended: a virtual environment.

## Setup

```bash
python -m venv .venv
# Linux/macOS
source .venv/bin/activate
# Windows PowerShell
.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
```

## Run tests

```bash
python -m pytest
```

## Engineering expectations

- Keep simulator behaviour deterministic.
- Validate inputs at module boundaries.
- Add tests for normal behaviour, invalid inputs, and failure conditions.
- Do not describe simulated behaviour as real-network capability.
- Do not add custom cryptographic algorithms.
- Do not add live network scanning, packet injection, or device configuration without a separate threat review and explicit authorization model.
- Keep dependencies minimal and development tooling separate from runtime dependencies.

## Pull requests

Describe the research question addressed, implementation details, tests run, benchmark impact, and any remaining limitations. A feature is not complete until its acceptance tests pass.
