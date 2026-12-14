# Contributing to aegis-gate

Contributions to the Python gateway, TypeScript SDK (`@aegis-gate/sdk`), Admin Console, and observability stack are welcome!

## Local Development Setup

### Python Gateway (Python 3.11+)

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

pytest --cov=aegis_gate --cov-report=term-missing
ruff check src tests benchmarks
ruff format --check src tests benchmarks
mypy src
python benchmarks/bench_gateway.py -n 200 -c 16
```

### TypeScript SDK & Admin Console (Node.js 20+)

```bash
cd packages/sdk
npm install
npm run build
npm test

cd ../../console
npm install
npm run build
```

## Architecture Guidelines

- Keep both the Python gateway core and TypeScript SDK **zero-runtime-dependency** for minimal supply-chain surface, predictable memory footprint, and fast cold start.
- Never commit real provider API keys, credit card numbers, or tenant secrets in tests or examples; synthesize test fixtures dynamically.
- Any new Admin API endpoint must be reflected in both `src/aegis_gate/server.py` and `packages/sdk/src/client.ts`.
