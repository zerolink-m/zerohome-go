#!/bin/sh
# Positive dual-CLI gate. Run only on a reviewed disposable Linux host.
# Usage: cli-cluster.sh --offline-reviewed --run-as UNUSED_UID --go /abs/go \
#          --module-cache /abs/pkg/mod [--build-cache /abs/cache] [--donor /abs/export-dir]
set -eu
umask 077
case $0 in
    /*) path=$0 ;;
    *) path=$PWD/$0 ;;
esac
exec /usr/bin/env -i LC_ALL=C /usr/bin/python3 -I -S -B "${path%/*}/cli-cluster-supervisor.py" "$@"
