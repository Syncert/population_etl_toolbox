#!/usr/bin/env python3
"""Write the analyst's dataset reference, docs/warehouse/analytics-datasets.md.

    python -m scripts.analytics_guide          # write it
    python -m scripts.analytics_guide --check  # exit 1 if it is out of date

Generated from the export registry and the committed warehouse schema
snapshot; it needs no database. Run it after a registry entry or a gold
column changes (the unit suite fails until you do).
"""

from __future__ import annotations

import sys
from pathlib import Path

# Runs from a checkout without the package installed (the host has no venv).
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from data_ingestion_toolbox.analytics_export.guide import main

if __name__ == "__main__":
    raise SystemExit(main())
