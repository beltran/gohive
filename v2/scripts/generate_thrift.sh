#!/bin/bash

# Generates the Thrift code of this module only. To generate it for both use ../scripts/generate_thrift.sh

MODULES=v2 exec bash "$(dirname "$0")/../../scripts/generate_thrift.sh"
