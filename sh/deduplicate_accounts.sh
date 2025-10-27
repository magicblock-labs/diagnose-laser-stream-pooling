#!/usr/bin/env bash
DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"

set -euo pipefail

DATA_DIR="$DIR/../data"
OUTPUT_FILE="$DATA_DIR/accounts.txt"

cat "$DATA_DIR"/*_accounts.txt | sort -u > "$OUTPUT_FILE"

echo "Deduplicated accounts written to $OUTPUT_FILE"
