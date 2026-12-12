#!/usr/bin/env bash
# LocalStack "ready" hook: create the raw lakehouse bucket.
set -euo pipefail
awslocal s3 mb "s3://${S3_RAW_BUCKET:-career-coach-raw}" || true
