#!/bin/sh
# Restore a backup made by backup.sh into an EMPTY stack (no volumes).
# Usage: deploy/restore.sh <backup-dir>
# Refuses if the database volume already exists. Erasures made after the backup
# are NOT reapplied: see OPERATIONS.md, "Backup and restore".
set -eu
cd "$(dirname "$0")"
umask 077
src=${1:?backup directory required}
( cd "$src" && shasum -a 256 -c SHA256SUMS >/dev/null ) || { echo "checksum mismatch" >&2; exit 1; }
if docker volume inspect remnexa_pgdata >/dev/null 2>&1 || docker volume inspect remnexa_data >/dev/null 2>&1; then
  echo "remnexa: volumes exist; restore only into an empty stack (docker compose down -v)" >&2
  exit 1
fi
mkdir -p secrets
cp "$src/pg_password" "$src/app_password" secrets/
docker compose up -d --wait postgres
docker compose exec -T postgres pg_restore -U postgres -d fabric --exit-on-error < "$src/fabric.dump"
docker compose run --rm --no-deps -T --entrypoint tar setup -C /data -xf - < "$src/data.tar"
./up.sh
