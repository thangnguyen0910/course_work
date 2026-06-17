#!/usr/bin/env bash
# Start a local DataHub stack (UI + GMS + dependencies).
# Requires: pip install 'acryl-datahub[datahub-docker]'
#
# UI:  http://localhost:9002  (admin / datahub)
# GMS: http://localhost:8080  (conflicts with Airflow webserver — stop one or remap ports)
set -euo pipefail
datahub docker quickstart "$@"
