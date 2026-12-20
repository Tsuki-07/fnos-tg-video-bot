#!/bin/sh
set -eu

PUID="${PUID:-1000}"
PGID="${PGID:-1000}"

mkdir -p /app/data /downloads

# Ensure mounted config dir and download folder root belong to the target NAS user.
chown -R "${PUID}:${PGID}" /app/data
chown "${PUID}:${PGID}" /downloads

exec gosu "${PUID}:${PGID}" python -m app.main
