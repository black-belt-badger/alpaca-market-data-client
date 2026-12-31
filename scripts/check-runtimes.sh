#!/bin/sh
# Populate the locked Stack cache before entering the isolated namespace.
set -eu
cd "$(dirname "$0")/.."
exec unshare -Urn sh -eu -c '
    ip link set lo up
    test "$(ip -o link show | cut -d" " -f2)" = lo:
    ip -br link
    exec runghc -Wall -Werror scripts/CheckRuntimes.hs
'
