#!/bin/sh
# One command: generate local secrets once, build, migrate, start, wait healthy.
set -eu
cd "$(dirname "$0")"
umask 077
mkdir -p secrets
for name in pg_password app_password; do
  [ -s "secrets/$name" ] || openssl rand -hex 24 > "secrets/$name"
done
docker compose up -d --build --wait
docker compose cp api:/data/remnexa/owner.token secrets/owner.token >/dev/null
chmod 600 secrets/owner.token
echo "remnexa: http://127.0.0.1:${REMNEXA_PORT:-8811}  key: $(pwd)/secrets/owner.token"
