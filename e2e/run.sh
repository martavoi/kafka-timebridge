#!/usr/bin/env bash
# End-to-end tests: starts a broker, a backend and timebridge with Docker
# Compose, runs ./e2e against them, and always tears the stack down.
#
#   BACKEND   memory (default), mongodb or couchbase
#   SCALE     timebridge instances (default 1)
#   PREBUILT  1: test the image already tagged ghcr.io/martavoi/kafka-timebridge:latest
#             (CI tests the one GoReleaser built); otherwise build it from source
set -euo pipefail
cd "$(dirname "$0")/.."

export BACKEND="${BACKEND:-memory}"
SCALE="${SCALE:-1}"

export E2E_BROKER=localhost:9092
export E2E_INPUT_TOPIC=timebridge
export E2E_DEST_TOPIC=e2e-destination
export E2E_ERROR_TOPIC=e2e-error

# Read by docker-compose.yaml. A 1s poll: the default 5s times the tests out.
export KAFKA_ERROR_TOPIC=$E2E_ERROR_TOPIC
export SCHEDULER_POLL_INTERVAL_SECONDS=1
export LOG_LEVEL=debug

# A project of its own, so tearing it down leaves your local stack's data.
compose() { docker compose -p timebridge-e2e "$@"; }

finish() {
  status=$?
  if [ "$status" -ne 0 ]; then
    compose logs timebridge broker | tail -n 300
  fi
  compose down -v --remove-orphans >/dev/null 2>&1 || true
  exit "$status"
}
trap finish EXIT

couchbase_cli() { compose exec -T couchbase /opt/couchbase/bin/couchbase-cli "$@"; }

init_couchbase() {
  local ready=
  for _ in $(seq 1 90); do
    if couchbase_cli server-info -c localhost -u Administrator -p password >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 1
  done
  [ -n "$ready" ] || { echo "couchbase did not start within 90s" >&2; return 1; }

  local auth=(-c localhost -u timebridge -p 123456)
  couchbase_cli cluster-init -c localhost \
    --cluster-username timebridge --cluster-password 123456 \
    --services data,index,query --cluster-ramsize 512 --cluster-index-ramsize 256
  couchbase_cli bucket-create "${auth[@]}" --bucket timebridge \
    --bucket-type couchbase --bucket-ramsize 256 --wait
  couchbase_cli collection-manage "${auth[@]}" --bucket timebridge --create-scope timebridge
  couchbase_cli collection-manage "${auth[@]}" --bucket timebridge --create-collection timebridge.messages
  # The index service needs a moment before it takes queries.
  sleep 5
}

case "$BACKEND" in
  memory) compose up -d --wait broker ;;
  mongodb) compose up -d --wait broker mongodb ;;
  couchbase)
    compose up -d couchbase
    compose up -d --wait broker
    init_couchbase
    ;;
  *) echo "unknown BACKEND: $BACKEND" >&2; exit 2 ;;
esac

for topic in "$E2E_INPUT_TOPIC" "$E2E_DEST_TOPIC" "$E2E_ERROR_TOPIC"; do
  compose exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
done

build=--build
[ "${PREBUILT:-}" = 1 ] && build=--no-build
compose up -d "$build" --scale "timebridge=$SCALE" timebridge

# "Successfully subscribed" is logged at debug level, once the consumer is up.
subscribed=
for _ in $(seq 1 30); do
  if compose logs timebridge 2>&1 | grep "Successfully subscribed" >/dev/null; then
    subscribed=1
    break
  fi
  sleep 1
done
[ -n "$subscribed" ] || { echo "timebridge did not subscribe within 30s" >&2; exit 1; }

CGO_ENABLED=1 go test -v -timeout 120s -count=1 ./e2e/
