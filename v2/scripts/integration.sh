#!/bin/bash

# Runs the integration tests of this module only. To run them for both use ../scripts/integration.sh

MODULES=v2 exec bash "$(dirname "$0")/../../scripts/integration.sh"
