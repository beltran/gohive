#!/bin/bash

# Runs in both modules the tests that have to pass with every server, the ones of real_server_test.go.
# It starts the server in Docker and removes it at the end:
#   scripts/servers.sh hive
#   scripts/servers.sh spark [TAG]

set -eu

cd "$(dirname "$0")/.."

SERVER=${1:-}
CONTAINERS=""
FAILED=0

function run() {
    # run NAME ARGUMENTS_OF_DOCKER_RUN
    local name=$1
    shift
    docker rm -f -v "gohive-$name" > /dev/null 2>&1 || true
    CONTAINERS="$CONTAINERS gohive-$name"
    docker run -d --name "gohive-$name" "$@" > /dev/null
}

function wait_for() {
    # wait_for NAME PORT. From inside of the container, because Docker opens the port outside before the server does
    for _ in $(seq 1 240); do
        if docker exec "gohive-$1" bash -c "echo > /dev/tcp/localhost/$2" 2> /dev/null; then
            return
        fi
        if [ "$(docker inspect -f '{{.State.Running}}' "gohive-$1")" != "true" ]; then
            break
        fi
        sleep 1
    done
    echo "$1 didn't start"
    return 1
}

function run_tests() {
    # run_tests ADDRESS AUTH TRANSPORT
    for module in . v2; do
        echo "Testing $SERVER, module=$module, transport=$3"
        (cd "$module" && SERVER_ADDRESS=$1 AUTH=$2 TRANSPORT=$3 go test -v -run "^TestRealServer") || FAILED=1
    done
}

function stop() {
    if [ "$?" != 0 ]; then
        for container in $CONTAINERS; do
            echo "Last logs of $container:"
            docker logs --tail 100 "$container" 2>&1 || true
        done
    fi
    for container in $CONTAINERS; do
        docker rm -f -v "$container" > /dev/null 2>&1 || true
    done
    if [ "$SERVER" = "hive" ]; then
        bash scripts/hive.sh stop
    fi
}

function hive() {
    bash scripts/hive.sh start binary-none
    run_tests 127.0.0.1:10000 NONE binary
}

function spark() {
    # A server can only have one transport
    for transport in binary:10000 http:10001; do
        run "spark-${transport%:*}" -p "${transport#*:}:10000" -w /tmp -e SPARK_NO_DAEMONIZE=1 "apache/spark:$1" \
            /opt/spark/sbin/start-thriftserver.sh --conf spark.sql.warehouse.dir=/tmp/warehouse \
            --hiveconf "hive.server2.transport.mode=${transport%:*}" \
            --hiveconf hive.server2.thrift.port=10000 --hiveconf hive.server2.thrift.http.port=10000
    done
    wait_for spark-binary 10000
    wait_for spark-http 10000
    run_tests 127.0.0.1:10000 NONE binary
    run_tests 127.0.0.1:10001 NONE http
}

case "$SERVER" in
    hive|spark) ;;
    *) sed -n '3,6p' "$0"; exit 1 ;;
esac

trap stop EXIT

case "$SERVER" in
    hive) hive ;;
    spark) spark "${2:-3.5.10-scala}" ;;
esac

exit $FAILED
