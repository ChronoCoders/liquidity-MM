#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONPATH="${PWD}/src"
python -m compileall -q src tests
python -m unittest discover -s tests -v
python -m liquidity_mm demo --ticks 50 --out /tmp/liquidity-mm-gate-demo
python -m liquidity_mm --config examples/paper_config.json replay --file examples/ticks.jsonl --out /tmp/liquidity-mm-gate-replay
