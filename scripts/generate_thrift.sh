#!/bin/bash

# Generates the code of hiveserver, hive_metastore and gohivemeta from the files in thrift/, for both
# modules or only for the ones in $MODULES:
#   MODULES=v2 bash scripts/generate_thrift.sh
#
# To upgrade Thrift, first change the version in the go.mod of the modules, and $SHA256 here. The compiler has to
# be the same version as the library, so if it isn't the one that is installed it's built from the source.

set -euo pipefail

cd "$(dirname "$0")/.."

MODULES=${MODULES:-"v1 v2"}

# Of thrift-VERSION.tar.gz, Apache publishes it in https://archive.apache.org/dist/thrift/VERSION/
SHA256=e0fa5839a4c5c1d631b0931cf2c554ebbfa4e2fee3a9fb3ffd4f82ce4396c6e4

BUILD=$(mktemp -d)
trap 'rm -rf "$BUILD"' EXIT

function find_compiler() {
    # Leaves in $THRIFT the path of the compiler, for the version of Thrift $1
    if [ "$(thrift -version 2> /dev/null || true)" = "Thrift version $1" ]; then
        THRIFT=thrift
        return
    fi
    local source=$BUILD/thrift-$1
    THRIFT=$BUILD/compiler-$1
    if [ ! -x "$THRIFT" ]; then
        echo "Building the compiler of Thrift $1"
        curl -fsSL -o "$source.tar.gz" "https://archive.apache.org/dist/thrift/$1/thrift-$1.tar.gz"
        if ! echo "$SHA256  $source.tar.gz" | shasum -a 256 -c - > /dev/null; then
            echo "The SHA-256 of the source of Thrift $1 isn't the one in scripts/generate_thrift.sh"
            return 1
        fi
        tar xzf "$source.tar.gz" -C "$BUILD"
        # Only with the generator for Go. The parser is already generated in the releases, so this only needs
        # a C++ compiler. logging.cc is for the tests of Thrift.
        (cd "$source/compiler/cpp/src/thrift" && c++ -std=c++14 -w -I.. -o "$THRIFT" \
            $(ls ./*.cc | grep -v logging.cc) parse/*.cc audit/*.cpp \
            generate/{t_generator,t_go_generator,go_validator_generator,validator_parser}.cc)
    fi
}

function generate() {
    # Generates the code of the module in the current directory
    local version
    version=$(go list -m -f '{{.Version}}' github.com/apache/thrift)
    find_compiler "${version#v}"
    for file in HiveServer hive_metastore; do
        "$THRIFT" -nowarn -r --gen "go:package_prefix=$(go list -m)/" -out . "thrift/$file.thrift"
    done

    # This program isn't needed
    rm -r hiveserver/t_c_l_i_service-remote

    # Thrift generates methods with the same name as these fields, and it doesn't compile. In 0.25.0 it uses
    # other names for the fields, but that changes the API: https://issues.apache.org/jira/browse/THRIFT-6176
    perl -pi -e 's/(?<!\w)(IsSet(QueryParallelism|DefaultPoolPath|SchedulingPolicy))(?![\w(])/$1Param/g' \
        hive_metastore/hive_metastore.go
    gofmt -w hive_metastore
}

for module in $MODULES; do
    if [ "$module" = "v1" ]; then directory=.; else directory=$module; fi
    (cd "$directory" && generate)
done
