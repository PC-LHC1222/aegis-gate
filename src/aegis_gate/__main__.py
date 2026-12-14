"""Allow running aegis-gate via `python -m aegis_gate`."""

from __future__ import annotations

import sys

from aegis_gate.cli import main

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
