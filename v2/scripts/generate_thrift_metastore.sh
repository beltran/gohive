#!/bin/bash

# The code of the metastore is generated with the rest, because all of it needs the same version of Thrift

exec bash "$(dirname "$0")/generate_thrift.sh"
