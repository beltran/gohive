#!/bin/bash

# Runs in both modules the tests that have to pass with every server, the ones of real_server_test.go.
# It starts the server in Docker and removes it at the end:
#   scripts/servers.sh hive [VERSION]     Without a version, the 3.1.3 of the integration tests
#   scripts/servers.sh spark [TAG]
#   scripts/servers.sh kyuubi [VERSION]   Its images are only for amd64
#   scripts/servers.sh flink [VERSION]    1.20 is the last one that can be used like Hive
#   scripts/servers.sh impala [VERSION]   Its images are only for amd64, and they take several GB

set -eu

cd "$(dirname "$0")/.."

export SERVER=${1:-}
NETWORK=gohive-servers
CONTAINERS=""
FAILED=0

function pull() {
    # All the images at the same time. If one fails, `docker run` tries it again and shows the error
    local image
    for image in "$@"; do
        docker image inspect "$image" > /dev/null 2>&1 || docker pull -q "$image" > /dev/null 2>&1 &
    done
}

function run() {
    # run NAME ARGUMENTS_OF_DOCKER_RUN. The other containers can connect to it by its name
    local name=$1
    shift
    docker rm -f -v "gohive-$name" > /dev/null 2>&1 || true
    CONTAINERS="$CONTAINERS gohive-$name"
    docker run -d --name "gohive-$name" --network $NETWORK --network-alias "$name" "$@" > /dev/null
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

function zookeeper() {
    # zookeeper IMAGE. The images of Hive have its files
    run zookeeper -p 2181:2181 --entrypoint bash "$1" -c "
        printf 'tickTime=2000\ndataDir=/tmp/zookeeper\nclientPort=2181\n' > /tmp/zoo.cfg
        exec java -cp '/opt/hive/lib/*:/opt/hadoop/share/hadoop/common/lib/*' org.apache.zookeeper.server.ZooKeeperServerMain /tmp/zoo.cfg"
    wait_for zookeeper 2181
}

function run_tests() {
    # run_tests ADDRESS AUTH TRANSPORT. Both modules at the same time, the output of v2 is shown at the end
    export SERVER_ADDRESS=$1 AUTH=$2 TRANSPORT=$3
    wait # for the compilation
    (cd v2 && go test -v -run "^TestRealServer") > "$TEMPORARY/v2" 2>&1 &
    local v2=$!
    echo "Testing $SERVER, module=v1, transport=$3"
    go test -v -run "^TestRealServer" || FAILED=1
    wait $v2 || FAILED=1
    echo "Testing $SERVER, module=v2, transport=$3"
    cat "$TEMPORARY/v2"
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
    rm -rf "$TEMPORARY"
    if [ "$SERVER" = "hive" ] && [ -z "$CONTAINERS" ]; then
        bash scripts/hive.sh stop
    fi
}

function hive() {
    if [ -z "$1" ]; then
        bash scripts/hive.sh start binary-none
        run_tests 127.0.0.1:10000 NONE binary
        return
    fi
    zookeeper "apache/hive:$1"
    run hive -p 10000:10000 -p 10001:10001 -e SERVICE_NAME=hiveserver2 -e SERVICE_OPTS="-Dhive.server2.transport.mode=all \
        -Dhive.server2.support.dynamic.service.discovery=true -Dhive.zookeeper.quorum=zookeeper" "apache/hive:$1"
    wait_for hive 10000
    wait_for hive 10001
    export ZOOKEEPER=127.0.0.1:2181
    run_tests 127.0.0.1:10000 NONE binary
    run_tests 127.0.0.1:10001 NONE http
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

function kyuubi() {
    # It starts Spark with the first connection, and it has its own ZooKeeper
    run kyuubi -p 10009:10009 -p 10010:10010 -p 2181:2181 -v "$PWD/scripts/kyuubi:/opt/kyuubi/conf:ro" "apache/kyuubi:$1-spark"
    wait_for kyuubi 10009
    wait_for kyuubi 10010
    export ZOOKEEPER=127.0.0.1:2181 ZOOKEEPER_NAMESPACE=kyuubi
    run_tests 127.0.0.1:10009 NONE binary
    run_tests 127.0.0.1:10010 NONE http
}

function flink() {
    # Flink needs a metastore. The tables are in a volume that both share, and both write in it as root.
    local maven=https://repo1.maven.org/maven2/org/apache/flink lib=/opt/flink/lib warehouse=/opt/hive/data/warehouse
    local connector="flink-sql-connector-hive-3.1.3_2.12" hadoop="flink-shaded-hadoop-2-uber"
    local image="flink:$1-scala_2.12-java8"
    pull "$image"
    curl -fsSL --retry 3 -o "$TEMPORARY/hive.jar" "$maven/$connector/$1/$connector-$1.jar"
    curl -fsSL --retry 3 -o "$TEMPORARY/hadoop.jar" "$maven/$hadoop/2.8.3-10.0/$hadoop-2.8.3-10.0.jar"
    docker volume rm -f gohive-flink > /dev/null
    run metastore -u root -v gohive-flink:$warehouse -e SERVICE_NAME=metastore apache/hive:3.1.3
    wait_for metastore 9083
    run flink -p 10000:10000 -v gohive-flink:$warehouse -v "$PWD/scripts/flink:/opt/hive-conf:ro" \
        -v "$TEMPORARY/hive.jar:$lib/hive.jar:ro" -v "$TEMPORARY/hadoop.jar:$lib/hadoop.jar:ro" \
        --entrypoint bash "$image" -c "bin/jobmanager.sh start &&
            bin/taskmanager.sh start -Dtaskmanager.numberOfTaskSlots=4 &&
            exec bin/sql-gateway.sh start-foreground -Dsql-gateway.endpoint.type=hiveserver2 \
                -Dsql-gateway.endpoint.hiveserver2.catalog.hive-conf-dir=/opt/hive-conf"
    wait_for flink 10000
    run_tests 127.0.0.1:10000 NOSASL binary
}

function impala() {
    # Like docker/quickstart.yml in the repository of Impala. The tables are in a volume that all of them share.
    local image="apache/impala:$1" logs="-redirect_stdout_stderr=false -logtostderr"
    local shared="-v gohive-impala:/user/hive/warehouse -v $PWD/scripts/impala:/opt/impala/conf:ro"
    docker volume rm -f gohive-impala > /dev/null
    pull "$image-impala_quickstart_hms" "$image-statestored" "$image-catalogd" "$image-impalad_coord_exec"
    wait
    run metastore -v gohive-impala:/var/lib/hive -v gohive-impala:/user/hive/warehouse \
        -v "$PWD/scripts/impala:/opt/hive/conf:ro" "$image-impala_quickstart_hms" hms
    run statestored "$image-statestored" $logs
    run catalogd $shared "$image-catalogd" $logs -hms_event_polling_interval_s=1
    run impalad $shared -p 21050:21050 -p 28000:28000 "$image-impalad_coord_exec" $logs -mem_limit=4gb \
        -default_query_options=default_file_format=parquet,default_transactional_type=insert_only
    wait_for impalad 21050
    wait_for impalad 28000
    run_tests 127.0.0.1:21050 NOSASL binary
    run_tests 127.0.0.1:28000 NONE http
}

case "$SERVER" in
    hive|spark|kyuubi|flink|impala) ;;
    *) sed -n '3,9p' "$0"; exit 1 ;;
esac

TEMPORARY=$(mktemp -d)
trap stop EXIT
# Compile while the server starts. If it fails, the tests show the error
for module in . v2; do
    (cd "$module" && go test -run "^$" > /dev/null 2>&1) &
done
docker network inspect $NETWORK > /dev/null 2>&1 || docker network create $NETWORK > /dev/null

case "$SERVER" in
    hive) hive "${2:-}" ;;
    spark) spark "${2:-3.5.10-scala}" ;;
    kyuubi) kyuubi "${2:-1.13.0}" ;;
    flink) flink "${2:-1.20.6}" ;;
    impala) impala "${2:-4.5.3}" ;;
esac

exit $FAILED
