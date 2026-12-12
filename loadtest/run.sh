#!/usr/bin/env bash
# Load-test scenarios against the compose stack. Usage: loadtest/run.sh <scenario>
#   reads | steady | peak | whale | replay | check
# Every knob is an env var (see loadtest section in README.md); output lands in loadtest/results/.
set -euo pipefail
cd "$(dirname "$0")/.."

scenario=${1:?usage: loadtest/run.sh reads|steady|peak|whale|replay|check}
COMPOSE=${COMPOSE:-docker compose}
READ_RATE=${READ_RATE:-200}
export BASE_URL=${BASE_URL:-http://host.docker.internal:8000}
export TENANTS=${TENANTS:-1000}
export WHALE_SHARE=${WHALE_SHARE:-0.2}
mkdir -p loadtest/results
out=loadtest/results/$scenario-$(date +%Y%m%dT%H%M%S)
failed=0 # k6 threshold or producer failure; checks still run, the exit code reports it

secs() { # 90 | 90s | 2m | 1h -> seconds
    local v=${1%[smh]}
    case $1 in *h) echo $((v * 3600)) ;; *m) echo $((v * 60)) ;; *) echo "$v" ;; esac
}

k6() { # duration; exit status is non-zero when a threshold fails
    docker run --rm -i --add-host=host.docker.internal:host-gateway \
        -v "$PWD/loadtest:/loadtest" \
        -e BASE_URL -e TENANTS -e WHALE_SHARE -e RATE="$READ_RATE" -e DURATION="$1" \
        grafana/k6 run --quiet --summary-export "/loadtest/results/$(basename "$out")-k6.json" \
        /loadtest/k6/reads.js 2>&1 | tee "$out-k6.txt"
}

produce() { uv run python loadtest/producer.py "$@" 2>&1 | tee "$out-producer.txt"; }
check() { uv run python loadtest/check_consistency.py "$@" 2>&1 | tee -a "$out-check.txt"; }
lag() { uv run python loadtest/lag.py "$@" 2>&1 | tee -a "$out-lag.txt"; }

# Producer and k6 run side by side; the scenario fails if either does.
load() { # rate duration [producer args...]
    local rate=$1 duration=$2
    shift 2
    # Subshell so `wait` reports the producer's status, not tee's.
    (produce --rate "$rate" --duration "$duration" --duplicate-share 0.01 --late-share 0.01 "$@") &
    local producer=$!
    local k6_status=0
    k6 "$(secs "$duration")s" || k6_status=$?
    wait "$producer"
    return "$k6_status"
}

case $scenario in
reads) k6 "${DURATION:-5m}" ;;
steady)
    load "${RATE:-116}" "${DURATION:-30m}" || failed=1
    lag --until-lag 0 --interval 2 --timeout 600
    check
    ;;
peak)
    load "${RATE:-1200}" "${DURATION:-15m}" || failed=1
    lag --until-lag 0 --interval 2 --timeout 1800
    check
    ;;
whale)
    # Tenant 1's events are held for BACKLOG, then released in one burst while steady traffic
    # and reads continue for CATCHUP more. Lag is polled from the release until it drains.
    backlog=$(secs "${BACKLOG:-1h}")
    catchup=$(secs "${CATCHUP:-30m}")
    load "${RATE:-116}" "$((backlog + catchup))s" --whale-backlog "${backlog}s" &
    loader=$!
    sleep "$backlog"
    echo "backlog released; measuring catch-up (lag back under ${LAG_OK:-500})" | tee -a "$out-lag.txt"
    lag --until-lag "${LAG_OK:-500}" --interval 2 --timeout "$catchup"
    wait "$loader" || failed=1
    check
    ;;
replay)
    # Rewind the consumer group by REWIND and let it re-consume: dedup must keep every total
    # unchanged and the rollup must still equal raw. The group must be idle to reset offsets.
    check --snapshot "$out-before.json"
    $COMPOSE --profile ingest stop ingest
    $COMPOSE exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server localhost:19092 --group "${KAFKA_GROUP_ID:-usage-ingest}" \
        --topic usage-events --reset-offsets --by-duration "${REWIND:-PT1H}" --execute |
        tee "$out-reset.txt"
    $COMPOSE --profile ingest start ingest
    sleep 5
    lag --until-lag 0 --interval 2 --timeout 1800
    check --compare "$out-before.json"
    ;;
check) check ;;
*)
    echo "unknown scenario: $scenario" >&2
    exit 2
    ;;
esac
echo "results: $out-*"
exit "$failed"
