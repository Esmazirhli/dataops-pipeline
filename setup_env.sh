#!/usr/bin/env bash
# Çalışan rustfs ve postgres container'larından ayarları okuyup .env üretir
# ve traindb veritabanını (yoksa) oluşturur. Şifreleri ekrana yazmaz.
set -euo pipefail
cd "$(dirname "$0")"

from_container() { # container değişken varsayılan
  local v
  v=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$1" | sed -n "s/^$2=//p" | head -1)
  printf '%s' "${v:-$3}"
}
random() { LC_ALL=C od -An -N16 -tx1 /dev/urandom | tr -d ' \n'; }

PG_USER=$(from_container postgres POSTGRES_USER postgres)
PG_PASSWORD=$(from_container postgres POSTGRES_PASSWORD "")
PG_DB=$(from_container postgres POSTGRES_DB "$PG_USER")

if [ -f .env ]; then
  echo ".env zaten var, dokunulmadı."
else
  umask 077
  cat > .env <<EOF
REPO_URL=https://github.com/Esmazirhli/dataops-pipeline.git
S3_ENDPOINT=http://host.docker.internal:9000
S3_ACCESS_KEY='$(from_container rustfs RUSTFS_ACCESS_KEY rustfsadmin)'
S3_SECRET_KEY='$(from_container rustfs RUSTFS_SECRET_KEY rustfsadmin)'
PG_HOST=postgres
PG_NETWORK=dataops-odev_default
PG_PORT=5432
PG_USER='$PG_USER'
PG_PASSWORD='$PG_PASSWORD'
SSH_PASSWORD=$(random)
AIRFLOW_DB_PASSWORD=$(random)
EOF
  echo ".env oluşturuldu."
fi

if [ "$(docker exec postgres psql -U "$PG_USER" -d "$PG_DB" -tAc "SELECT 1 FROM pg_database WHERE datname='traindb'")" = "1" ]; then
  echo "traindb zaten var."
else
  docker exec postgres psql -U "$PG_USER" -d "$PG_DB" -c "CREATE DATABASE traindb"
fi
echo "TAMAM"
