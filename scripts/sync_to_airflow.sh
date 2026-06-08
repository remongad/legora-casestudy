#!/usr/bin/env bash
#
# Sync the source-controlled, bind-mounted Airflow directories (dags/, dbt/)
# into the Airflow environment. This is the single deploy seam: the workflow
# decides *what* changed; this script decides *how* it ships, based on
# DEPLOY_TARGET. Keeping the transport here (not in YAML) makes it runnable and
# testable locally, the same way it runs in CI.
#
# Env contract (set by .github/workflows/sync-airflow.yml):
#   DEPLOY_TARGET   none | ssh | managed   (default: none -> dry run)
#   SYNC_DAGS       "true" if dags/ changed
#   SYNC_DBT        "true" if dbt/ changed
#   FORCE_ALL       "true" -> sync both dirs regardless of the diff
#   SSH_HOST/SSH_USER/SSH_KEY/REMOTE_PATH   (DEPLOY_TARGET=ssh only)
#
# Runtime-only artifacts are never shipped: target/, dbt_packages/, logs and
# __pycache__ are resolved/created on the host, not pushed from CI.

set -euo pipefail

DEPLOY_TARGET="${DEPLOY_TARGET:-none}"
FORCE_ALL="${FORCE_ALL:-false}"

# --- Decide which directories to ship -------------------------------------
dirs=()
if [[ "${SYNC_DAGS:-false}" == "true" || "$FORCE_ALL" == "true" ]]; then
  dirs+=("dags")
fi
if [[ "${SYNC_DBT:-false}" == "true" || "$FORCE_ALL" == "true" ]]; then
  dirs+=("dbt")
fi

if [[ ${#dirs[@]} -eq 0 ]]; then
  echo "Nothing to sync (no changes in dags/ or dbt/)."
  exit 0
fi

echo "DEPLOY_TARGET=$DEPLOY_TARGET"
echo "Directories to sync: ${dirs[*]}"

# Excludes: runtime/build artifacts that must not overwrite the host's copies.
RSYNC_EXCLUDES=(
  --exclude '__pycache__/'
  --exclude '*.pyc'
  --exclude 'target/'
  --exclude 'dbt_packages/'
  --exclude 'logs/'
)

case "$DEPLOY_TARGET" in
  none)
    # Dry run: show exactly what a real sync would move, change nothing.
    echo "[dry-run] No transport configured. Would mirror:"
    for d in "${dirs[@]}"; do
      rsync -azni --delete "${RSYNC_EXCLUDES[@]}" "./$d/" "/tmp/airflow-dryrun/$d/" \
        | sed 's/^/  /' || true
    done
    echo "[dry-run] Set DEPLOY_TARGET (ssh|managed) + secrets to deploy for real."
    ;;

  ssh)
    : "${SSH_HOST:?SSH_HOST required}"
    : "${SSH_USER:?SSH_USER required}"
    : "${SSH_KEY:?SSH_KEY required}"
    : "${REMOTE_PATH:?REMOTE_PATH required}"

    keyfile="$(mktemp)"
    trap 'rm -f "$keyfile"' EXIT
    printf '%s\n' "$SSH_KEY" > "$keyfile"
    chmod 600 "$keyfile"
    ssh_opts="-i $keyfile -o StrictHostKeyChecking=accept-new"

    # Mirror each dir into the bind-mount root on the host. --delete keeps the
    # remote an exact copy (removed files disappear) while excludes protect
    # runtime artifacts.
    for d in "${dirs[@]}"; do
      echo "rsync ./$d/ -> $SSH_USER@$SSH_HOST:$REMOTE_PATH/$d/"
      rsync -az --delete "${RSYNC_EXCLUDES[@]}" \
        -e "ssh $ssh_opts" \
        "./$d/" "$SSH_USER@$SSH_HOST:$REMOTE_PATH/$d/"
    done

    # Refresh Airflow so the new files take effect. dbt deps only when dbt/
    # changed; reserialize so DAG edits show without waiting for the scan.
    refresh=""
    for d in "${dirs[@]}"; do
      if [[ "$d" == "dbt" ]]; then
        refresh+="docker compose exec -T airflow /opt/airflow/dbt_venv/bin/dbt deps --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt; "
      fi
    done
    refresh+="docker compose exec -T airflow airflow dags reserialize"
    # shellcheck disable=SC2029
    ssh $ssh_opts "$SSH_USER@$SSH_HOST" "cd $REMOTE_PATH && $refresh"
    ;;

  managed)
    # Managed Airflow (MWAA / Astronomer / Cloud Composer) deploys via the
    # provider, not rsync: DAGs to the backing object store and the dbt project
    # baked into the image.
    #   MWAA:      aws s3 sync ./dags s3://<bucket>/dags --delete
    #   Composer:  gcloud composer environments storage dags import ...
    #   Astronomer: astro deploy <deployment-id>
    # Left as a documented stub: pick a provider, wire its CLI + auth here.
    echo "[managed] Stub. Wire the provider CLI for: ${dirs[*]}"
    echo "[managed] See docs/cicd-decisions.md for the per-provider mechanism."
    exit 0
    ;;

  *)
    echo "Unknown DEPLOY_TARGET='$DEPLOY_TARGET' (expected none|ssh|managed)" >&2
    exit 1
    ;;
esac

echo "Sync complete."
