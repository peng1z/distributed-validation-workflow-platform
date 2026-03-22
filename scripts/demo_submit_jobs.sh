#!/usr/bin/env bash
set -euo pipefail

curl -s http://localhost:8000/v1/jobs \
  -X POST \
  -H "content-type: application/json" \
  -d '{
    "template_name":"pytest-suite",
    "priority":9,
    "timeout_sec":5,
    "max_retries":2,
    "target_capabilities":{"os":"linux","runtime":"python3.11","gpu":false},
    "params":{"steps":3,"step_delay_ms":200,"fail_until_attempt":1},
    "submitted_by":"demo-operator"
  }'
echo

curl -s http://localhost:8000/v1/jobs \
  -X POST \
  -H "content-type: application/json" \
  -d '{
    "template_name":"gpu-validation",
    "priority":5,
    "timeout_sec":4,
    "max_retries":0,
    "target_capabilities":{"os":"linux","runtime":"python3.11","gpu":true},
    "params":{"steps":2,"step_delay_ms":400},
    "submitted_by":"demo-operator"
  }'
echo

