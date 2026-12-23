#!/bin/bash
# Load one ENCODE regulatory release into BigQuery, replacing the previous one all-or-none.
#
#   scripts/load_encode.sh <dataset> gs://<bucket>/<root>/releases/<release>
#
# <dataset> is required and has no default, so a rehearsal load cannot land in production by
# omission; name the production dataset explicitly to load it.
#
# ccre, ccre_gene_links, encode_biosamples and tf_motif_sites are replaced in ONE transaction
# (load_data.py --transaction): biosample_id is stable across releases but a newer
# release can hold ids an older encode_biosamples lacks, so a reader joining ccre.activity or
# ccre_gene_links.biosamples from one release to encode_biosamples from another would silently
# lose those biosamples. Each table's staged row count must equal
# the manifest's, or nothing is touched.
#
# The release root holds manifest.json:
#   {"files": {"<table>": ["<path relative to the release root>", ...], ...},
#    "rows":  {"<table>": <total rows over that table's files>, ...}}
# with an entry for each of the four tables. A table may span several files (BigQuery refuses
# a gzip over 4 GB); they are staged in one load job.
#
# Tables must exist first (scripts/setup_bigquery.sh with DATASET_ID=<dataset>). Env:
# PROJECT_ID (default: the project of the application-default credentials).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "${SCRIPT_DIR}/lib/common.sh"

usage() { echo "usage: $0 <dataset> gs://<bucket>/<root>/releases/<release>"; }
if [ "${1:-}" = "--help" ] || [ "${1:-}" = "-h" ]; then
  usage
  exit 0
fi
if [ "$#" -ne 2 ] || [ -z "$1" ] || [[ "$2" != gs://*/releases/* ]]; then
  usage >&2
  exit 2
fi
DATASET_ID="$1"
RELEASE_URI="${2%/}"
RELEASE="${RELEASE_URI##*/}"
PROJECT_ID="${PROJECT_ID:-$("$PY" -c 'import google.auth; print(google.auth.default()[1] or "")' 2>/dev/null || true)}"
if [ -z "${PROJECT_ID}" ]; then
  echo "PROJECT_ID is not set and the application-default credentials name no project" >&2
  exit 2
fi

ts "Loading ENCODE release ${RELEASE} into ${PROJECT_ID}.${DATASET_ID}"

SPEC="$("$PY" - "${RELEASE_URI}" <<'PYEOF'
import json
import sys
from urllib.parse import quote

import google.auth
from google.auth.transport.requests import AuthorizedSession

TABLES = ("ccre", "ccre_gene_links", "encode_biosamples", "tf_motif_sites")

uri = sys.argv[1]
bucket, prefix = uri.removeprefix("gs://").split("/", 1)
creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/devstorage.read_only"])
r = AuthorizedSession(creds).get(
    f"https://storage.googleapis.com/storage/v1/b/{bucket}/o/{quote(prefix + '/manifest.json', safe='')}",
    params={"alt": "media"}, timeout=60)
r.raise_for_status()
m = r.json()
files, rows = m.get("files", {}), m.get("rows", {})


def relative(f):
    # a file must resolve under the release root: no absolute path, no other bucket, no `..`
    return isinstance(f, str) and f and not f.startswith("/") and "://" not in f and ".." not in f.split("/")


# type(), not isinstance(): a JSON `true` is a bool, and bool is an int subclass
missing = [t for t in TABLES if not isinstance(files.get(t), list) or not files[t]
           or not all(relative(f) for f in files[t]) or type(rows.get(t)) is not int]
if missing:
    sys.exit(f"{uri}/manifest.json lists no valid files or row count for {missing}")
json.dump([{"table": t, "gcs_uri": [f"{uri}/{f}" for f in files[t]], "expect_rows": rows[t]}
           for t in TABLES], sys.stdout, indent=1)
PYEOF
)"

# exec, so a SIGTERM to this script reaches load_data.py, which cancels its BigQuery jobs and
# drops its staging tables
exec "$PY" "${SCRIPT_DIR}/load_data.py" \
  --project "${PROJECT_ID}" \
  --dataset "${DATASET_ID}" \
  --transaction - <<<"${SPEC}"
