#!/bin/sh
# One-shot setup: installation directory, owner key, Fabric transport, tables.
# Idempotent: an existing installation is kept, migrations are additive.
set -eu
umask 077
dir=/data/remnexa
app=$(cat /run/secrets/app_password)
admin=$(cat /run/secrets/pg_password)
if [ ! -f "$dir/config.json" ]; then
  printf 'postgresql://brain_app:%s@postgres:5432/fabric\n' "$app" > /tmp/runtime-dsn
  remnexa init --directory "$dir" --tenant "${REMNEXA_TENANT:-customer}" \
    --database-file /tmp/runtime-dsn
  rm -f /tmp/runtime-dsn
  python - "$dir/config.json" <<'PY'
import json, os, sys
path = sys.argv[1]
config = json.load(open(path))
config["local_model"] = {
    "model": os.environ.get("REMNEXA_MODEL", "qwen3.5:4b-q4_K_M"),
    "url": "http://127.0.0.1:11434",
    "timeout_seconds": 120,
}
embedding = os.environ.get("REMNEXA_EMBEDDING_MODEL", "nomic-embed-text")
if embedding:  # empty = vector channel explicitly off; lexical search still works
    config["local_model"]["embedding_model"] = embedding
owner = config["keys"]["owner"]
owner["grants"]["default"] = list(owner["grants"]["default"]) + [
    "content_ingest", "content_read", "content_erase", "content_process"]
owner["content"] = {"default": {"producer": "owner", "all_objects": True}}
with open(path, "w") as stream:
    json.dump(config, stream, indent=2)
    stream.write("\n")
PY
  echo "remnexa: new installation in $dir"
fi
printf 'postgresql://postgres:%s@postgres:5432/fabric\n' "$admin" > /tmp/admin-dsn
remnexa init-transport --directory "$dir" --database-file /tmp/admin-dsn
rm -f /tmp/admin-dsn
remnexa init-db --directory "$dir"
python -m brain_memory.interfaces.work_cli init --directory "$dir" \
  --key-file "$dir/owner.token" --namespace default
echo "remnexa: database ready"
