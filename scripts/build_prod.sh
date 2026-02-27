#!/usr/bin/env bash
set -euo pipefail

docker build -f Dockerfile.prod -t voice-ai-bolna:prod .
