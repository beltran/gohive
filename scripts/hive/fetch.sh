#!/bin/bash
# fetch.sh PATH SHA256 DESTINATION [TAR_OPTIONS...]
# Downloads a release from the first mirror that has it, checks it and unpacks it.
set -eu
path=$1 sha256=$2 destination=$3
shift 3

for mirror in $MIRRORS; do
    echo "Downloading $mirror/$path"
    if curl -fsSL --retry 3 -o /tmp/release.tar.gz "$mirror/$path"; then
        break
    fi
done
echo "$sha256  /tmp/release.tar.gz" | sha256sum -c -
mkdir "$destination"
tar xzf /tmp/release.tar.gz -C "$destination" --strip-components 1 "$@"
rm /tmp/release.tar.gz
