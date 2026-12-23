# Genetics Results Database

BigQuery database for genetics fine-mapping, colocalization, and exome sequencing results with a REST API.

This is deployed as part of FinnGenie AI assistant (see [https://github.com/fulltiltgenomics/genetics-results-suite](https://github.com/fulltiltgenomics/genetics-results-suite)).

Cannot yet be used as is without access to restricted data.

## Loading data to BigQuery

The loaders run the Python helpers through the interpreter `scripts/lib/common.sh` resolves — `$PYTHON` if set, else `.venv/bin/python` (`uv sync`), else `python3` — and abort at startup, before any DELETE or TRUNCATE, if it cannot import `google-cloud-bigquery`.

[scripts/setup_bigquery.sh](scripts/setup_bigquery.sh) creates the BigQuery dataset and tables. It must run before the loaders: `scripts/load_data.py` inserts into the tables it made from `schemas/*.sql` and refuses to create one, since a loader-created table would carry neither the NOT NULL modes nor the column descriptions.

[scripts/load_credsets_coloc.sh](scripts/load_credsets_coloc.sh) loads credible sets and colocalization results

[scripts/load_pseudo.sh](scripts/load_pseudo.sh) loads pseudo credible sets (the files listed in the script)

[scripts/load_genebass_variants.sh](scripts/load_genebass_variants.sh) loads GeneBASS exome variant results (truncates `exome_variant_results`)

[scripts/load_genebass_gene.sh](scripts/load_genebass_gene.sh) loads GeneBASS gene burden results, unfiltered, from the ~4.5k per-trait files (truncates `gene_burden_results`)

[scripts/load_exome_variants_extra.sh](scripts/load_exome_variants_extra.sh) appends additional exome variant results (IBD)

[scripts/load_gene_burden_extra.sh](scripts/load_gene_burden_extra.sh) appends additional gene burden results, unfiltered (BipEx, IBD, SCHEMA1, SCHEMA2)

[scripts/load_brava_gene.sh](scripts/load_brava_gene.sh) appends BRaVa gene burden results, unfiltered, from the per-trait files (deletes its own `dataset = 'BRaVa'` rows first, so it does not depend on the GeneBASS truncate)

[scripts/load_asc.sh](scripts/load_asc.sh) loads the ASC 2026 autism exome release into `exome_gene_counts`, `exome_gene_bayes_results` and `exome_variant_counts` (deletes its own `dataset = 'ASC2'` rows from each first, then appends; run before `load_phenotypes.sh`)

[scripts/load_exome_variant_counts.sh](scripts/load_exome_variant_counts.sh) `<SCHEMA1|SCHEMA2|BipEx2>` loads that dataset's per-variant allele counts into `exome_variant_counts` (deletes the dataset's own rows first, then appends)

[scripts/load_asm_qtl.sh](scripts/load_asm_qtl.sh) loads ASM-QTL (allele-specific methylation) results

[scripts/load_peak_to_gene.sh](scripts/load_peak_to_gene.sh) loads Open4Gene peak-to-gene links (truncates `peak_to_gene`), which join peak-keyed caQTL credible sets to genes

[scripts/load_phenotypes.sh](scripts/load_phenotypes.sh) builds and loads the `phenotypes` and `datasets` metadata tables from `datasets.yaml` and the metadata files it references; re-run after any registry change

[scripts/load_open_chromatin.sh](scripts/load_open_chromatin.sh) loads the open-chromatin atlas (6 datasets)

[scripts/load_variant_effect.sh](scripts/load_variant_effect.sh) loads in-silico predicted variant effects on chromatin accessibility (ChromBPNet, FLARE)

[scripts/load_mpra.sh](scripts/load_mpra.sh) loads measured MPRA allelic activity (truncates `mpra`)

[scripts/load_hla.sh](scripts/load_hla.sh) loads FinnGen R14 classical HLA allele associations (truncates `hla_associations`)

[scripts/load_variant_annotation.sh](scripts/load_variant_annotation.sh) loads FinnGen R14 per-variant functional annotations (truncates `variant_annotation`)

[scripts/load_gnomad_variant_annotation.sh](scripts/load_gnomad_variant_annotation.sh) shards the served gnomAD sites file by chromosome and loads it (replaces `gnomad_variant_annotation` one chromosome at a time; needs a local copy of the file)

[scripts/load_gnomad_missense_constraint.sh](scripts/load_gnomad_missense_constraint.sh) loads the gnomAD v4.1.1 MPC scores and missense constraint regions (truncates `gnomad_mpc` and `gnomad_missense_constraint_regions`, creates both tables and views)

[scripts/load_gene_annotations.sh](scripts/load_gene_annotations.sh) builds and loads the HGNC/GENCODE gene reference table (truncates `gene_annotations`)

[scripts/load_dosage_sensitivity.sh](scripts/load_dosage_sensitivity.sh) loads the Collins et al. 2022 gene dosage-sensitivity scores (truncates `dosage_sensitivity`)

[scripts/load_rcnv_gene_associations.sh](scripts/load_rcnv_gene_associations.sh) loads the Collins et al. 2022 per-phenotype rCNV gene associations (truncates `rcnv_gene_associations`; run before `load_phenotypes.sh`)

[scripts/load_rcnv_segments.sh](scripts/load_rcnv_segments.sh) loads the Collins et al. 2022 disease-associated rCNV segments (truncates `rcnv_segments`)

[scripts/load_rcnv_window_associations.sh](scripts/load_rcnv_window_associations.sh) loads the Collins et al. 2022 sliding-window rCNV associations (truncates `rcnv_window_associations`)

[scripts/load_cellxgene.sh](scripts/load_cellxgene.sh) replaces every `cellxgene_*` table with one CELLxGENE release in a single transaction (`load_data.py --transaction SPEC.json`: every file is staged and counted against the release manifest first, so a failure changes nothing); the munge pipeline's driver runs it before flipping the release pointer

[scripts/load_encode.sh](scripts/load_encode.sh) replaces `ccre`, `ccre_gene_links`, `encode_biosamples` and `tf_motif_sites` with one ENCODE release in a single transaction, staged and counted against the release's `manifest.json` first; the BigQuery dataset is a required first argument with no default. It loads into existing tables and creates neither them nor the views: on a dataset that lacks them, apply the ENCODE files under `schemas/` first (`scripts/setup_bigquery.sh` does, but rebuilds every view in the dataset)

[scripts/load_missense_residue.sh](scripts/load_missense_residue.sh) replaces `missense_residue` with the variant-to-residue map of one protein structure release, read in place from the file the API serves (takes a release URI or the `releases/CURRENT` pointer; the dataset is `--dataset` only, with no default and no `DATASET_ID` fallback; staged and counted against the release manifest first, then replaced in one transaction)

## Server setup

Requires [uv](https://docs.astral.sh/uv/):

```bash
uv venv
uv pip install -r pyproject.toml
```

To run `tests/` as well, install the dev extra and run pytest from the repo root. The extra is
pytest, httpx (which starlette's `TestClient` needs) and **pytest-randomly**, which shuffles the
test order on every run and prints the seed — so two runs of the same tree legitimately execute
in different orders. Reproduce a run with `-p randomly --randomly-seed=<seed>`, or pin a fixed
order with `-p no:randomly` when bisecting:

```bash
uv pip install -r pyproject.toml --extra dev
pytest tests/
```

**Not `uv pip install -e '.[dev]'`.** That command cannot succeed here and never has:
`pyproject.toml` declares no `[build-system]`, so the build falls back to setuptools,
which refuses a flat layout carrying more than one top-level directory (`api`,
`schemas`, and `configs` once `sync-datasets.sh` has run). Nothing is lost by not
installing the project — `api` is reached through `sys.path` rather than as an installed
package, as described below — but the dev extra has to be requested against the
requirements file instead, or `ruff` and `pytest` never arrive.

`api` is a **namespace package** reached through `sys.path`, not an installed one, and
namespace packages merge every matching directory on `sys.path`. A `PYTHONPATH` pointing at
another checkout of this repo would therefore add that tree's `api/` to `api.__path__` and
let tests import source from it. `tests/conftest.py` aborts the run in `pytest_configure`
when any `api.__path__` entry falls outside the pytest rootdir
(genetics-results-suite-6o3); it is silent otherwise.

## Linting

```bash
ruff check                      # the whole repo
scripts/lint-staged.sh          # only what is staged — what the pre-commit hook runs
scripts/lint-staged.sh --all    # the whole repo, via the same resolution logic
```

Run `scripts/install-git-hooks.sh` once per clone. It wires `core.hooksPath`, which no
clone carries, so that `pre-commit` runs both `scripts/check-doc-drift.sh` (warns) and
`scripts/lint-staged.sh` (**blocks the commit** on a finding). `core.hooksPath` is shared
across worktrees, so that one run covers every worktree too.

The gate looks for ruff in this checkout's `.venv`, then the **main checkout's** (a
worktree has none of its own), then `PATH`, then `uvx` — and fails the commit if it finds
none, rather than passing it unchecked. `git commit --no-verify` is the deliberate bypass.

## Run the REST API server

Requires Google Cloud credentials configured.

```bash
PROJECT_ID=my-google-project DATASET_ID=genetics_results PORT=8080 python api/main.py
```

### Point local development at the dev dataset

`DATASET_ID` defaults to `genetics_results`, which is **production**. Starting the API
without setting it makes every local query — and therefore the whole local chain, since
chat-api and the browser BFF reach BigQuery only through this service — read production
data. Set it explicitly:

```bash
PROJECT_ID=phewas-development DATASET_ID=genetics_dev PORT=8080 python api/main.py
```

`phewas-development:genetics_dev` (`europe-west1`) holds every table and view in
`schemas/` (except the rCNV tables — `dosage_sensitivity` and `rcnv_*` — which are not seeded
there; `bq ls phewas-development:genetics_dev` is the live list) with a small subset of the
data (~3.6M rows / ~612 MB): chromosome 22 only for the
results tables (capped at 500k rows for `gene_burden_results` and `open_chromatin`),
`coloc_credsets` and `credible_sets` seeded from the credible-set IDs the loaded
`colocalization` rows reference so both directions of that pivot resolve, and complete
copies of the small tables — `datasets`, `phenotypes`, `gene_annotations` and
`hla_associations`, the last because it is chromosome 6 by construction. Every view returns
rows, but result *values* are not comparable with production and the dataset is not a
benchmark target.

No other *service setting* selects a dataset: `genetics-mcp-server` emits bare `<view>_v`
names, which db-api resolves against `DATASET_ID`, so it follows whichever dataset the API
is pointed at. `genetics-results-api` and `genetics-results-browser` name no BigQuery
dataset. See `docs/project-spec.md`.

## API endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | Health check |
| `/schema` | GET | Table schemas with column descriptions |
| `/stats` | GET | Database statistics and row counts |
| `/tables/{name}/sample` | GET | Sample rows from a table |
| `/query` | POST | Execute a SQL query |
| `/docs`, `/redoc`, `/openapi.json` | GET | Interactive API docs and OpenAPI schema |

Only single `SELECT` statements over the exposed views are accepted: every query is
dry-run first, and anything else (DDL, DML, scripts, or a `SELECT` touching other
tables) is rejected.

Every endpoint except `/health` requires `Authorization: Bearer $INTERNAL_API_SECRET`
when `INTERNAL_API_SECRET` is set. It is unset by default, which disables
authentication and logs a warning at startup — convenient locally, so the examples
below send no header.

## Example query

```bash
curl -X POST http://localhost:8080/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT gene_most_severe, chr, pos, pip FROM credible_sets WHERE pip > 0.9 ORDER BY pip DESC LIMIT 10"
  }'
```

Dry run (estimate bytes processed without executing):

```bash
curl -X POST http://localhost:8080/query \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT * FROM credible_sets WHERE chr = 1", "dry_run": true}'
```

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `PROJECT_ID` | google-project-id | GCP project ID (the default is a placeholder, set it) |
| `DATASET_ID` | genetics_results | BigQuery dataset name |
| `MAX_ROWS` | 100000 | Max rows returned per query |
| `MAX_BYTES_BILLED` | 107374182400 | Max bytes billed per query |
| `PORT` | 8080 | Server port |
| `CORS_ORIGINS` | http://localhost:3000,http://127.0.0.1:3000 | Comma-separated browser origins allowed by CORS |
| `DATASETS_CONFIG_PATH` | ./configs/datasets.yaml | Shared dataset/table metadata the API serves in `/schema` |
| `INTERNAL_API_SECRET` | (unset) | Shared secret required as `Authorization: Bearer` on every endpoint except `/health` |

## Tables

Queries go through a view (`<table>_v`) per table, which adds derived columns such as
`variant`, `maf` and `resource`. Bare base table names are allow-listed on `/query` but
resolve to the base table, so view-only columns (`maf`, and `resource` on most views) need
the `_v` name; the base-to-view aliasing applies only to `/schema` and
`/tables/{name}/sample`.

- **credible_sets** — fine-mapped credible set variants (FinnGen, Open Targets, eQTL Catalogue)
- **decode_pqtl_signals_v** — view only, no base table: one row per deCODE pQTL pseudo credible set, with `window_top` flagging the strongest lead of its aptamer within ±2 Mb (count signals with it, not with raw sets)
- **colocalization** — colocalization analysis results between datasets
- **coloc_credsets** — variants in colocalized credible sets
- **exome_variant_results** — exome variant associations (Genebass, IBD exome)
- **gene_burden_results** — gene burden test results, unfiltered (Genebass, BipEx2, IBD exome, SCHEMA1, SCHEMA2, BRaVa)
- **exome_gene_counts**, **exome_gene_bayes_results**, **exome_variant_counts** — count-based exome studies (ASC 2026 autism release): per-gene counts by variant class x inheritance mode, a per-gene Bayes factor and Bayesian FDR, and per-variant counts; no p-values or effect sizes. `exome_variant_counts` also holds the SCHEMA1, SCHEMA2 and BipEx2 per-variant case/control allele counts and allele numbers, analysed or not (`in_analysis`)
- **asm_qtl** — allele-specific methylation QTL results (deCODE)
- **gene_annotations** — whole-universe gene reference table (HGNC + GENCODE, gene-group lineage)
- **open_chromatin** — atlas of accessible/active chromatin regions by cell type/tissue/condition
- **variant_effect** — in-silico predicted variant effects on chromatin accessibility (ChromBPNet, FLARE)
- **mpra** — measured cis-regulatory allelic activity from a reporter assay (Siraj et al.)
- **variant_annotation** — FinnGen R14 per-variant functional annotations and allele frequencies
- **gnomad_mpc**, **gnomad_missense_constraint_regions** — gnomAD v4.1.1 MPC scores for every possible missense SNV per transcript, and the per-transcript missense constraint regions with observed and expected counts
- **gnomad_variant_annotation** — gnomAD per-variant frequencies by genetic ancestry group, VEP annotation (per-gene consequences as a typed array) and SpliceAI/Pangolin splice predictor scores
- **peak_to_gene** — Open4Gene peak-to-gene links, joining peak-keyed caQTL results to genes
- **hla_associations** — classical HLA allele associations (FinnGen R14; keyed by allele, not by variant)
- **dosage_sensitivity** — gene-level pHaplo/pTriplo dosage-sensitivity scores (Collins et al. 2022 rare-CNV map)
- **rcnv_gene_associations** — per-phenotype rare-CNV DEL/DUP gene association statistics (Collins et al. 2022; 54 HPO groups x 2 CNV types x 17,263 genes)
- **rcnv_segments** — the 163 disease-associated rare-CNV segments of the same study (Collins et al. 2022 Table S3), with GRCh38 and GRCh37 coordinates
- **rcnv_window_associations** — the same study's genome-wide sliding-window DEL/DUP association statistics, lifted to GRCh38 with the published GRCh37 interval kept (108 (phenotype, cnv_type) groups, 17,114-257,726 rows each, over 259,795 windows)
- **phenotypes** — trait metadata behind the results tables' phenotype codes, keyed by `(dataset, trait_original)`
- **datasets** — dataset registry: what each results-view `dataset` value is, its resource, version and credible-set caveats
- **cellxgene_\*** — CELLxGENE single-cell expression by cell type (daly only): a cross-dataset summary, per-dataset rows, and the release's datasets, groups and measured genes; keys are release-local, so the tables are only ever replaced together. Their views have no `exposed: true` entry in the canonical `datasets.yaml` `tables` block, so `/query`, `/schema` and `/tables/{name}/sample` do not serve them
- **ccre**, **ccre_gene_links**, **encode_biosamples**, **tf_motif_sites** — ENCODE regulatory layer (daly and finngen): cCRE registry V4 elements with per-biosample activity and bound TFs, rE2G enhancer-gene links per (cCRE, gene), the biosamples behind both, and JASPAR 2026 motif sites inside ChIP-seq peaks of the same factor; a release's arrays name `biosample_id`s only its own `encode_biosamples` is guaranteed to hold (the ids come from genetics-results-munge's append-only ledger, so a newer release can add ids but never reuses one), so the four are only ever replaced together
- **missense_residue** — possible missense variants mapped to the protein residue they change, one row per (variant, UniProt accession); the release it was loaded from is in `release`

## License

MIT

