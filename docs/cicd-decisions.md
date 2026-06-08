# CI/CD Design Decisions — Section 3

How code changes get from a pull request into the running Airflow + dbt
environment, safely. This note covers the **deploy/sync** half (implemented);
the **CI gate** half is scoped below but deferred.

> **Decision for this repo:** a GitHub Actions workflow
> (`.github/workflows/sync-airflow.yml`) triggered on changes to the two
> source-controlled, bind-mounted directories — `dags/` and `dbt/` — that ships
> them through a single, transport-agnostic seam
> (`scripts/sync_to_airflow.sh`). The transport is chosen by the `DEPLOY_TARGET`
> variable and defaults to a no-op **dry run**, so the workflow is safe to run
> anywhere without secrets.

---

## 1. What is actually deployed, and why only two dirs

The compose file bind-mounts five dirs: `dags/`, `dbt/`, `logs/`, `data/`,
`plugins/`. Only **`dags/` and `dbt/`** are source-controlled artifacts a change
should propagate. `logs/` and `data/` are runtime state, and `plugins/` is empty
here — deploying them from CI would clobber host state. So the path filter and
the sync both scope to `dags/**` and `dbt/**`.

Within those, build/runtime artifacts are **excluded** from the sync
(`target/`, `dbt_packages/`, `logs/`, `__pycache__/`): they are resolved on the
host (`dbt deps`) or regenerated, and rsync `--delete` would otherwise fight the
host over them.

## 2. Trigger: path-filtered, on merge to main

- `on.push` to `main` with `paths: [dags/**, dbt/**]` — the workflow only fires
  when something deployable changed.
- A second `paths-filter` step splits *which* of the two changed, so a
  dbt-only change doesn't reserialize DAGs and a DAG-only change doesn't run
  `dbt deps`. Cheaper, and smaller blast radius per deploy.
- `workflow_dispatch` with `force_all` for manual full re-syncs (first-time
  bootstrap, or recovering a drifted environment).
- `concurrency` with `cancel-in-progress: false` — never interrupt an in-flight
  deploy; a half-applied rsync is worse than a queued one.
- The `sync` job runs in a GitHub **Environment** (`airflow`) so deploys can
  require approval and read protected secrets.

## 3. The transport seam (`DEPLOY_TARGET`)

The workflow decides *what* changed; the script decides *how* it ships. Keeping
the transport in a script (not YAML) makes it runnable and testable locally —
the same command CI runs. One variable selects the target:

| `DEPLOY_TARGET` | Mechanism | When it fits | Trade-off |
|---|---|---|---|
| **`none`** (default) | `rsync -ni` dry run — itemizes what *would* move, changes nothing | forks, PRs, first read of the diff | does not deploy; purely a preview |
| **`ssh`** | `rsync --delete` over SSH into the host's bind-mount root, then `dbt deps` (if dbt changed) + `airflow dags reserialize` | self-managed Airflow on a VM running this compose stack | you own the box, keys, and uptime; rsync is simple but stateful — `--delete` mirrors exactly, so excludes matter |
| **`managed`** | provider-native: `aws s3 sync` (MWAA), `gcloud composer storage dags import` (Composer), `astro deploy` (Astronomer) | managed Airflow; no host to SSH into | least ops, but DAGs ship to an object store and the **dbt project is baked into the image**, not rsynced — a different release unit |

The `managed` branch is a documented stub: pick a provider, wire its CLI + auth.
The `ssh` branch is a complete reference implementation.

### Why "just design it" lands on this shape

The case doesn't fix the orchestration host, so hard-coding one transport would
be a guess. Abstracting behind `DEPLOY_TARGET` lets the *same* workflow target a
laptop (dry run), a VM (ssh), or managed Airflow (managed) by flipping one
variable — which is exactly the "describe what you'd do where implementation
takes longer" the brief invites, without pretending infra we don't have.

## 4. Deferred: the CI gate (separate `ci.yml`, runs on PRs)

Sync answers "ship it"; it does **not** answer "is it safe to ship." That is a
distinct workflow that must be green *before* merge, so this deploy only ever
sees vetted code:

- **Lint** — `sqlfluff` on `dbt/models`, `ruff` on `dags/`.
- **dbt parse/compile** — catches broken `ref()`/contract drift without a warehouse.
- **dbt build on ephemeral DuckDB** — the same `dbt build` this repo already
  runs, against a throwaway DB seeded with fixtures; contracts + data tests are
  the PR gate. (This is the "automated testing beyond dbt's defaults" the case
  asks for: the tests already exist — CI just runs them on every PR.)
- **DAG import check** — `python -c "import"` / `airflow dags list-import-errors`
  so a syntax error never reaches the scheduler.
- **A staging environment** — PRs deploy to a `staging` target (a second
  `DEPLOY_TARGET` env) for a real-data smoke test before main.

Deferred deliberately to keep this change sync-only; the seam and path filters
above are already shaped to drop a `staging` target in without restructuring.

---

## 5. Triggers to revisit

| Trigger | Move to |
|---|---|
| Airflow moves to a managed provider | implement the `managed` branch; dbt project ships in the image, not via rsync |
| dbt project grows / slot-based deploys needed | replace rsync-of-dbt with an image build + `astro deploy` / container push |
| Multiple environments (dev/staging/prod) | promote `DEPLOY_TARGET` to a per-environment matrix; gate prod behind required reviewers |
| DAG count grows large | swap full rsync for git-on-the-host (`git pull`) so deploys are atomic + revertable by SHA |
