#!/usr/bin/env bash
set -euo pipefail

npm run typecheck
npm run build
python -m compileall backend
