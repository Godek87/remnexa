#!/bin/sh
# Full backup of a running stack: PostgreSQL dump + installation directory +
# local secrets. The result is private (0700) and contains every live original.
# Usage: deploy/backup.sh [target-dir]   (default deploy/backups/<UTC timestamp>)
set -eu
cd "$(dirname "$0")"
umask 077
out=${1:-backups/$(date -u +%Y%m%dT%H%M%SZ)}
mkdir -p "$out"
docker compose exec -T postgres pg_dump -U postgres -d fabric -Fc > "$out/fabric.dump"
docker compose run --rm --no-deps -T --entrypoint tar setup -C /data -cf - remnexa > "$out/data.tar"
cp secrets/pg_password secrets/app_password "$out/"
( cd "$out" && shasum -a 256 fabric.dump data.tar > SHA256SUMS )
echo "remnexa: backup in $out ($(du -sh "$out" | cut -f1))"
