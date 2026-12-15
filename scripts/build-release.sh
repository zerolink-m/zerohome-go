#!/usr/bin/env bash
# Build a candidate bundle from committed Go sources only. No installation.
set -euo pipefail
umask 077
if [[ $# != 2 || ! $1 =~ ^(amd64|arm64)$ || $2 != /* ]]; then
    printf 'Usage: %s amd64|arm64 /absolute/new-archive.tar.gz\n' "$0" >&2
    exit 2
fi
arch=$1
out=$2
if [[ -e $out || -L $out || ! -d $(dirname -- "$out") ]]; then
    printf 'Output must be a new file in an existing directory.\n' >&2
    exit 2
fi
repo=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
export GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1 GIT_ALLOW_PROTOCOL=''
revision=$(git -C "$repo" rev-parse --verify 'HEAD^{commit}')
work=$(mktemp -d -- "$(dirname -- "$out")/.zerohome-build.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/src" "$work/bundle"
git -C "$repo" archive "$revision" cmd internal go.mod go.sum LICENSE | tar -xf - -C "$work/src"
cd "$work/src"
export GOENV=off GOWORK=off GOFLAGS='' GOPROXY=off GOTOOLCHAIN=local GOVCS='*:off' CGO_ENABLED=0 GOOS=linux GOARCH="$arch"
unset GOAMD64 GOARM64 GOEXPERIMENT
version=$(go env GOVERSION)
[[ $version == go1.26.8 ]] || { printf 'Expected Go 1.26.8.\n' >&2; exit 1; }
go mod verify
go build -mod=readonly -trimpath -buildvcs=false -o "$work/bundle/" ./cmd/zerohome ./cmd/zerohome-media-worker ./cmd/zerohome-retention
cp LICENSE "$work/bundle/"
cd "$work/bundle"
printf 'revision=%s\ntoolchain=%s\nplatform=linux/%s\ncgo=0\n' "$revision" "$version" "$arch" > BUILDINFO
sha256sum BUILDINFO LICENSE zerohome zerohome-media-worker zerohome-retention > SHA256SUMS
sha256sum --check SHA256SUMS
tar --format=gnu --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner --mode='u=rwX,go=rX' -cf - . | gzip -n > "$work/candidate.tar.gz"
# Same-filesystem, no-replace publication, even under concurrent builders.
ln -T -- "$work/candidate.tar.gz" "$out"
sha256sum -- "$out"
