#!/usr/bin/env bash
# Nightly backup of every VeloKV node's data volume to the VM's block volume.
#
# Each archive holds the node's Raft logs, Raft state, snapshots and SSTables. A node restored from
# such an archive recovers like after a crash: torn log tails are cut off and the state machine is
# rebuilt from its newest snapshot plus the Raft log; the other replicas fill in anything newer.
#
# Install (runs at 03:15 every night, keeps 7 days):
#   crontab -e
#   15 3 * * * $HOME/velokv/deploy/oracle/backup.sh >> $HOME/velokv-backup.log 2>&1
set -euo pipefail

BACKUP_DIR="${BACKUP_DIR:-/mnt/velokv-backup}"
KEEP_DAYS="${KEEP_DAYS:-7}"
PROJECT="${COMPOSE_PROJECT_NAME:-velokv}"
STAMP="$(date +%Y-%m-%d_%H%M)"

mkdir -p "$BACKUP_DIR"
for node in 1 2 3; do
  volume="${PROJECT}_velokv-${node}-data"
  if ! docker volume inspect "$volume" > /dev/null 2>&1; then
    echo "$(date -Is) skip: volume $volume not found"
    continue
  fi
  archive="velokv-${node}-${STAMP}.tar.gz"
  docker run --rm \
    -v "${volume}:/data:ro" \
    -v "${BACKUP_DIR}:/backup" \
    alpine:3.20 \
    tar czf "/backup/${archive}" -C /data .
  echo "$(date -Is) wrote ${BACKUP_DIR}/${archive} ($(du -h "${BACKUP_DIR}/${archive}" | cut -f1))"
done

find "$BACKUP_DIR" -name 'velokv-*.tar.gz' -mtime "+${KEEP_DAYS}" -print -delete
echo "$(date -Is) backup done"
