#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Usage: $0 <application-jar> <config-file>" >&2
  exit 2
fi

spark-submit \
  --class com.example.adlstransfer.TransferApplication \
  --master yarn \
  --deploy-mode cluster \
  "$1" \
  --config "$2"

