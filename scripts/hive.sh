#!/bin/bash

# Starts and stops the servers that the integration tests need, in Docker:
#   scripts/hive.sh start MODE   MODE is binary-kerberos, http-kerberos or binary-none
#   scripts/hive.sh stop
#   scripts/hive.sh image        prints the name of the image, which depends on what's in scripts/hive
#
# `start` also leaves in both modules the files that the tests read: hdfs.keytab, client.cer.pem
# and client.cer.key. The logs of the servers go to $HIVE_LOGS.

set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
REPOSITORY=${HIVE_IMAGE_REPOSITORY:-ghcr.io/beltran/gohive-test-hive}
HIVE_LOGS=${HIVE_LOGS:-/tmp/gohive-hive-logs}
# The network and the names of the containers matter: for Kerberos, the address of
# each container has to resolve to hs2.example.com, hm.example.com...
NETWORK=com
CONTAINERS="hs2.example hm.example kerberos.example"

function image() {
    # The same files always give the same name, so a change in them can't use an old image
    echo "$REPOSITORY:$(cd "$ROOT/scripts/hive" && git ls-files -co --exclude-standard | LC_ALL=C sort \
        | xargs git hash-object | git hash-object --stdin | cut -c1-12)"
}

function ensure_image() {
    if docker image inspect "$1" > /dev/null 2>&1; then
        return
    fi
    if ! docker pull "$1"; then
        echo "$1 isn't published, building it"
        docker build -t "$1" "$ROOT/scripts/hive"
    fi
}

function running() {
    [ "$(docker container inspect -f '{{.State.Running}}' "$1" 2> /dev/null)" = "true" ]
}

function run() {
    local name=$1 port=$2
    shift 2
    docker run -d --rm --network $NETWORK --name "$name.example" --hostname "$name.example.com" \
        -p "$port:$port" "$IMAGE" "$@" > /dev/null
    docker logs -f "$name.example" > "$HIVE_LOGS/$name.log" 2>&1 &
}

function wait_for() {
    # From inside of the container, because Docker opens the port outside before Hive does.
    # curl can't be used here, it fails with a server that doesn't speak HTTP.
    for _ in $(seq 1 240); do
        if docker exec "$1.example" bash -c "echo > /dev/tcp/$1.example.com/$2" 2> /dev/null; then
            return
        fi
        if ! running "$1.example"; then
            break
        fi
        sleep 0.5
    done
    echo "$1 didn't start. These are its last logs, the rest are in $HIVE_LOGS"
    tail -n 100 "$HIVE_LOGS/$1.log"
    return 1
}

function stop() {
    for container in $CONTAINERS; do
        if running "$container"; then
            docker stop -t 2 "$container" > /dev/null
        fi
        # They are started with --rm, but Docker removes them a bit after they stop
        for _ in $(seq 1 50); do
            docker container inspect "$container" > /dev/null 2>&1 || break
            sleep 0.1
        done
    done
}

function start() {
    local mode=$1 started=$SECONDS
    case "$mode" in
        binary-kerberos|http-kerberos|binary-none) ;;
        *) echo "Unknown mode: $mode"; return 1 ;;
    esac
    IMAGE=$(image)
    ensure_image "$IMAGE"
    stop
    docker network inspect $NETWORK > /dev/null 2>&1 || docker network create $NETWORK > /dev/null
    mkdir -p "$HIVE_LOGS"

    if [ "$mode" != "binary-none" ]; then
        run kerberos 88 kdc
    fi
    if [ "$mode" = "binary-kerberos" ]; then
        run hm 9083 metastore "$mode"
    fi
    run hs2 10000 hiveserver2 "$mode"
    wait_for hs2 10000

    for file in hdfs.keytab client.cer.pem client.cer.key; do
        docker cp "hs2.example:/var/keytabs/$file" "$ROOT/$file" > /dev/null
        cp "$ROOT/$file" "$ROOT/v2/$file"
    done
    echo "Hive is ready in mode $mode after $((SECONDS - started)) seconds"
}

case "${1:-}" in
    start) start "${2:-binary-kerberos}" ;;
    stop) stop ;;
    image) image ;;
    *) sed -n '3,10p' "$0"; exit 1 ;;
esac
