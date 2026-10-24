#!/usr/bin/env bash
# Keep-alive load for an Oracle Cloud Always Free VM.
#
# Oracle may reclaim Always Free instances that look idle for 7 days (low CPU, network and memory
# use; see deploy/oracle/README.md). This script drives real traffic through the cluster for a few
# minutes: several worker containers loop put/get calls with the velokv CLI inside the Docker
# network. Each CLI call starts a JVM, which also adds CPU load.
#
# Install (runs at minute 0 of every hour, 5 minutes of load):
#   crontab -e
#   0 * * * * $HOME/velokv/deploy/oracle/keepalive.sh >> $HOME/velokv-keepalive.log 2>&1
set -euo pipefail

cd "$(dirname "$0")/../.."
DURATION_SECONDS="${DURATION_SECONDS:-300}"
WORKERS="${WORKERS:-4}"
COMPOSE="docker compose -f docker-compose.yml -f deploy/oracle/docker-compose.prod.yml"
SERVERS="velokv-1:9091,velokv-2:9091,velokv-3:9091"

echo "$(date -Is) keepalive: ${WORKERS} workers for ${DURATION_SECONDS}s"
for i in $(seq 1 "$WORKERS"); do
  $COMPOSE run --rm -T --entrypoint sh cli -c "
    end=\$(( \$(date +%s) + ${DURATION_SECONDS} )); n=0
    while [ \$(date +%s) -lt \$end ]; do
      key=keepalive:${i}:\$(( n % 500 ))
      velokv --server ${SERVERS} put \$key \$(date +%s%N) > /dev/null
      velokv --server ${SERVERS} get \$key > /dev/null
      n=\$(( n + 1 ))
    done
    echo worker ${i}: \$n put/get pairs" &
done
wait
echo "$(date -Is) keepalive done"
