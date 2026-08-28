#!/usr/bin/env sh
set -eu
: "${MYSQL_HOST:?MYSQL_HOST is required}"
: "${MYSQL_USER:?MYSQL_USER is required}"
: "${MYSQL_PASSWORD:?MYSQL_PASSWORD is required}"
: "${MYSQL_DATABASE:=smart_campus_life}"
: "${BACKUP_DIR:=./backups}"
mkdir -p "$BACKUP_DIR"
export MYSQL_PWD="$MYSQL_PASSWORD"
mysqldump -h "$MYSQL_HOST" -u "$MYSQL_USER" --single-transaction --routines --events "$MYSQL_DATABASE" | gzip > "$BACKUP_DIR/${MYSQL_DATABASE}-$(date +%Y%m%d-%H%M%S).sql.gz"
