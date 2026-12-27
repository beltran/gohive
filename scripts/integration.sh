#!/bin/bash

# Runs the integration tests of both modules, or only of the ones in $MODULES:
#   MODULES=v2 bash scripts/integration.sh

set -eu

cd "$(dirname "$0")/.."

MODULES=${MODULES:-"v1 v2"}

function directory() {
    if [ "$1" = "v1" ]; then echo .; else echo "$1"; fi
}

function run_tests() {
    # run_tests TAGS COVERAGE_FILE TESTS_FOR_V1 TESTS_FOR_V2
    local tests
    for module in $MODULES; do
        if [ "$module" = "v1" ]; then tests=$3; else tests=$4; fi
        (cd "$(directory "$module")" && go test -tags "$1" -covermode=count -coverprofile="$2.part" -v -run "$tests") || {
            echo "Failed module=$module, TRANSPORT=$TRANSPORT, AUTH=$AUTH, SSL=$SSL"
            docker logs hs2.example
            exit 2
        }
    done
}

function run_examples() {
    for module in $MODULES; do
        for example in main main_meta main_connector; do
            if [ -f "$(directory "$module")/example/$example.go" ]; then
                (cd "$(directory "$module")" && go run -tags "kerberos" "example/$example.go")
            fi
        done
    done
}

function authenticate() {
    export KRB5CCNAME=/tmp/krb5_gohive
    kdestroy || true
    kinit -c $KRB5CCNAME -kt ./hdfs.keytab hive/hs2.example.com@EXAMPLE.COM
    klist
}

function binaryKerberos() {
    # Tests with binary transport and kerberos authentication
    bash scripts/hive.sh start binary-kerberos
    authenticate
    export TRANSPORT="binary" AUTH="KERBEROS" SSL="0" METASTORE_SKIP="0"
    run_tests "integration kerberos" a . .
    run_examples
}

function httpKerberos() {
    # Tests with http transport and kerberos authentication
    bash scripts/hive.sh start http-kerberos
    authenticate
    export TRANSPORT="http" AUTH="KERBEROS" SSL="1" METASTORE_SKIP="1"
    run_tests "integration kerberos" b TestFetchDatabase TestSQLShowDatabases
}

function binaryNone() {
    # Tests with binary transport and none authentication
    bash scripts/hive.sh start binary-none
    export TRANSPORT="binary" AUTH="NONE" SSL="0" METASTORE_SKIP="1"
    # The only phase that isn't built with Kerberos. The tests of NULLs run here because in the
    # first one the metastore is in another container, so dropping a table doesn't delete its rows.
    local tests="TestKerberosIsNotBuilt|TestTypesWithNulls|TestRowMapAllTypesWithNull"
    run_tests "integration" c "TestFetchDatabase|$tests" "TestSQLShowDatabases|$tests"
}

function join_coverage() {
    echo "mode: count" > coverage.out
    for module in $MODULES; do
        grep -h -v "mode: count" "$(directory "$module")"/{a,b,c}.part >> coverage.out
    done
}

export SKIP_UNSTABLE="1"

trap 'bash scripts/hive.sh stop' EXIT

binaryKerberos
httpKerberos
binaryNone
join_coverage
