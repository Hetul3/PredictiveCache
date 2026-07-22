#!/bin/sh
set -eu

port="${PCACHE_TEST_PORT:-$((55000 + ($$ % 5000)))}"
pcache_tmp_root="${PCACHE_TMPDIR:-/tmp}"
if [ ! -d "$pcache_tmp_root" ]; then
	echo "temporary directory root does not exist: $pcache_tmp_root" >&2
	exit 1
fi
tmpdir="$(mktemp -d "$pcache_tmp_root/predictivecache-pg.XXXXXX")"

cleanup() {
	if [ -f "$tmpdir/data/postmaster.pid" ]; then
		pg_ctl -D "$tmpdir/data" -m fast stop >/dev/null
	fi
	rm -rf "$tmpdir"
}
trap cleanup EXIT INT TERM

initdb -D "$tmpdir/data" --auth=trust --no-locale --encoding=UTF8 >/dev/null
pg_ctl -D "$tmpdir/data" -o "-F -p $port -k $tmpdir" -l "$tmpdir/postgres.log" start >/dev/null

PCACHE_TEST_DATABASE_URL="host=$tmpdir port=$port dbname=postgres user=$(id -un) sslmode=disable" \
	go test ${PCACHE_GO_TEST_FLAGS:-} -tags=integration -count=1 ./...
