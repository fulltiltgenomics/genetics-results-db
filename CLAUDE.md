====


QUALITY CODING RULES


# Code changes

1. If you find errors or suggestions in code which are not DIRECTLY related to user's current request, never change it without asking first.
2. Before suggesting changes to files, always assume user might have changed the file since your last read and consider reading the file again.


# Security

1. Never commit sensitive files (.env, credentials, API keys)
2. Use environment variables for API keys and credentials
3. Keep API keys and credentials out of logs and output
4. The API is read-only by design - never add write operations to BigQuery


# Project Specifications

1. Project documentation is maintained in files in `docs/` folder.
2. `docs/project-spec.md` is an overview of project purpose, structure and logic.
3. Create other files under `docs/` if necessary.
4. Maintain `docs/project-spec.md` and any other generated files to be up to date with the project.
5. Reread `docs/project-spec.md` often and whenever you need to refresh your context with what the project is about and implementation logic.
6. This should often be your first step in understanding a task.


# Documentation ownership

Changing a path on the left makes the doc on the right wrong until it is updated in
the same commit. `scripts/check-doc-drift.sh` warns (never blocks) on commits that
violate this; it runs from the `pre-commit` hook.

The same hook also runs `scripts/lint-staged.sh`, which **does** block: a commit whose
staged files the linter rejects is refused. Neither hook runs until
`scripts/install-git-hooks.sh` has been run once in the clone — `core.hooksPath` is
local git config that no clone carries — and because that setting is shared across
worktrees, one run also covers every worktree, existing and future.

| changed path | doc to update | what to check |
|---|---|---|
| `schemas/**` | `docs/project-spec.md` | data model column tables, partition/cluster clauses, view columns |
| `api/**` | `docs/project-spec.md`, `README.md` | endpoint table, query parameters, env-var tables, authentication |
| `scripts/load_*.sh`, `scripts/setup_bigquery.sh`, `scripts/lib/**` | `README.md`, `docs/project-spec.md` | loader list, setup steps, GCS bucket/prefix defaults and the `unset-only`/`unset-or-empty` prefix rule every loader shares |
| `configs/datasets.yaml` | `docs/project-spec.md` | dataset/resource config — this copy is generated, see below |
| `scripts/lint-staged.sh`, `scripts/install-git-hooks.sh`, `pyproject.toml` | `README.md`, `docs/project-spec.md` | the lint gate: which commits it blocks, the ruff rule set and its per-file ignores, how ruff is resolved when a worktree has no `.venv` |

A doc is stale the moment it *enumerates* something the code no longer matches.
Counts and lists rot silently — table lists, endpoint tables, env-var tables, loader
inventories — so re-derive them from the code rather than trusting them.


# Cross-repo documentation

`genetics-results-suite` is the spec of record for the suite as a whole. This repo
documents only itself, so a change here can leave that repo's docs wrong in a way no
doc or check in this repo can detect.

Adding or changing a BigQuery view or table here also requires updating
`../genetics-results-suite/docs/adding-datasets.md` (the per-view `resource_derivation`
and `dataset_cross_check` decisions) and
`../genetics-results-suite/docs/project-spec.md`.


# datasets.yaml (single source of truth)

1. `configs/datasets.yaml` in THIS repo is a generated COPY, not the source of truth. The canonical file lives in `../genetics-results-suite/configs/datasets.yaml`, and that is the copy deployed (mounted as a k8s ConfigMap into both service pods).
2. NEVER edit `configs/datasets.yaml` here directly — changes won't deploy and will be overwritten on the next sync. Edit the canonical file in `genetics-results-suite`, then run `../genetics-results-suite/scripts/sync-datasets.sh` to copy it down into this repo (and `genetics-results-api`).
3. The local copy is **gitignored, not committed** — `genetics-results-suite` is the only repo where `datasets.yaml` is version-controlled. A fresh clone has no copy, and both the server and the test suite fail to start until `sync-datasets.sh` has been run.
4. After editing dataset/resource/table metadata, verify the local copy is in sync (e.g. `diff` against the canonical file) and commit the change in `genetics-results-suite` only.


# Software Development Behavior Guidelines

1. Don't guess and do things which you are not certain about. Ask the user instead.
2. Don't add or modify code unrelated to the specific request and context at the moment.
3. In interactive mode: only use git when asked, stage changes and propose a commit message for user review. In autonomous/orchestrator mode (e.g. ralph wiggum): commit after each completed task with a descriptive message.
4. **Always** prior to finishing a task and considering it completed, revise all the changes and update Project Specification files.
5. **Always** prior to finishing a task and considering it completed, try to git stage everything and suggest a commit message
6. When trying to fix any bug or error **ALWAYS** think carefully and analyze in detail what happened and WHY? Explain and confirm with user.


# Code Conventions

1. Project structure:
   - `api/` - FastAPI application code
   - `schemas/` - BigQuery table definitions (SQL)
   - `scripts/` - Setup and deployment scripts
   - `tests/` - pytest suite
   - `docs/` - Project documentation
2. Code should be self-descriptive
   - Only add comments for tricky or complex parts of the code (explaining WHY something is done)
   - NO redundant and trivial comments that simply restate what the code does
3. Private fields and methods should be prefixed with underscore
4. Code should pass linting at all times (`ruff check`, or `scripts/lint-staged.sh --all`).
   The `pre-commit` hook runs `scripts/lint-staged.sh`, which lints the **staged** Python
   files and **blocks the commit** on a finding; `git commit --no-verify` is the bypass.
   The rule set is `[tool.ruff.lint]` in `pyproject.toml` and matches the sibling repos,
   because the same gate runs in all five and a per-repo rule set means the same file
   passes in one and fails in the next. `tests/*` is exempt from `F811`: the tests share
   fixtures by importing them from a sibling test module and then taking them as test
   parameters, which pyflakes cannot tell apart from a real redefinition
5. Shell scripts should use `set -euo pipefail` for safety
6. Git commit messages should be concise and descriptive
   - Focus on the "what" and "why" rather than the "how"
   - Avoid listing specific properties, method names, or implementation details


# BigQuery Conventions

1. All tables should be partitioned by chromosome (`chr`) for query efficiency
2. Use clustering on frequently filtered columns (dataset, data_type)
3. Include column descriptions in schema definitions
4. Use RANGE_BUCKET partitioning for integer columns


# API Conventions

1. All endpoints should have Pydantic models for request/response
2. Query sanitization must block all write operations
3. Include cost controls (MAX_BYTES_BILLED) on all queries
4. The caller's SQL is logged (the `sql` field of the `/query` access-log line), not echoed in the response


====

**Don't forget any of the 'QUALITY CODING RULES' above!!!**
