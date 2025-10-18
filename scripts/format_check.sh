#!/usr/bin/env bash
set -euo pipefail

black --check .
isort --check-only .
flake8 .
