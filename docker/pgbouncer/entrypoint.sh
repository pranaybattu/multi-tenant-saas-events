#!/bin/sh
# Builds the auth file from env so passwords never live in the repo or the image.
set -eu
umask 077
printf '"api" "%s"\n"ingest" "%s"\n' "$API_DB_PASSWORD" "$INGEST_DB_PASSWORD" > /tmp/userlist.txt
exec pgbouncer "$@"
