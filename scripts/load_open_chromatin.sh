#!/bin/bash
# Load open-chromatin atlas data from GCS into BigQuery (Product A).
# The canonical/tabix TSVs already carry the table's columns including the
# `dataset` column, so no --const-column injection is needed. The numeric
# `chrom` string is converted to INT64 `chr` by load_data.py (CHR_STRING_TABLES).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "${SCRIPT_DIR}/lib/common.sh"

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project)}"
DATASET_ID="${DATASET_ID:-genetics_results}"
GCS_BUCKET="${GCS_BUCKET:-bucket-name}"
GCS_PREFIX="$(resolve_gcs_prefix unset-or-empty "")"

ts "Loading open-chromatin data into ${PROJECT_ID}.${DATASET_ID}"

# Each entry: "<dataset-id>|<resource>". The GCS layout is per-resource/per-dataset:
# gs://<bucket>/<prefix>open_chromatin/<resource>/<layout>/<dataset-id>.tsv.gz
# <layout> names the column layout the munge wrote (genetics-results-munge
# peak_utils.LAYOUT): v2 added cell_type_name and cell_type_context. The files
# are read by column position, so this script and the schema move with it.
LAYOUT="v2"
OPEN_CHROMATIN_FILES=(
  "marderstein_open_chromatin|marderstein"
  "li_brain_open_chromatin|li_brain_atac"
  "catlas_open_chromatin|catlas"
  "epimap_open_chromatin|epimap"
  "calderon_open_chromatin|calderon_immune"
  "rosmap_open_chromatin|rosmap_brain"
)

echo ""
ts "=== Loading open-chromatin results ==="
first_open_chromatin=true
for entry in "${OPEN_CHROMATIN_FILES[@]}"; do
  dataset_id="${entry%%|*}"
  resource="${entry#*|}"
  gcs_uri="gs://${GCS_BUCKET}/${GCS_PREFIX}open_chromatin/${resource}/${LAYOUT}/${dataset_id}.tsv.gz"
  if ! gsutil -q stat "${gcs_uri}" 2>/dev/null; then
    ts "ERROR: ${gcs_uri} not found"
    exit 1
  fi
  ts "Loading ${gcs_uri} (dataset=${dataset_id}, resource=${resource})..."
  if [ "$first_open_chromatin" = true ]; then
    disposition="WRITE_TRUNCATE"
    first_open_chromatin=false
  else
    disposition="WRITE_APPEND"
  fi
  "$PY" "${SCRIPT_DIR}/load_data.py" \
    --project "${PROJECT_ID}" \
    --dataset "${DATASET_ID}" \
    --table open_chromatin \
    --gcs-uri "${gcs_uri}" \
    --write-disposition "${disposition}"
done

echo ""
ts "=== open-chromatin data loading complete ==="

echo ""
ts "Table row counts:"
report_row_counts open_chromatin
