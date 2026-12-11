#!/bin/sh
# Makes room for an etcd snapshot in SNAPSHOT_DIR before etcdctl writes
# it there, and fails when there is not enough. Runs before the snapshot
# in the same pod (see buildEtcdSnapshotJob), from the executor image.
#
# A control-plane node's etcd usually keeps its data on the same
# filesystem. etcd stops when it cannot write its log, and the kubelet
# starts evicting pods once less than 10% of the filesystem is free (its
# default nodefs.available threshold), so the snapshot is only written
# when, after it, both 10% of the filesystem and 1 GiB stay free.
set -eu

: "${SNAPSHOT_DIR:?SNAPSHOT_DIR must be set}"
# The file name prefix of this upgrade's snapshots, one per hop.
: "${UPGRADE_PREFIX:?UPGRADE_PREFIX must be set}"
# etcd's database file, mounted read-only only to read its size: a
# snapshot is a copy of it, so it is as large.
: "${ETCD_DB:?ETCD_DB must be set}"
# How many snapshots of other upgrades to keep beside this one's.
KEEP_OTHERS="${KEEP_OTHERS:-2}"
MIN_FREE_KIB="${MIN_FREE_KIB:-1048576}"
MIN_FREE_PERCENT="${MIN_FREE_PERCENT:-10}"

# Every snapshot holds every Secret in the cluster.
chmod 0700 "$SNAPSHOT_DIR"
cd "$SNAPSHOT_DIR"

# etcdctl writes to NAME.part and renames it when done, so a .part file is
# a snapshot that was cut off.
for f in *.part; do
	if [ -e "$f" ]; then
		echo "Removing unfinished etcd snapshot $f"
		rm -f -- "$f"
	fi
done

# Newest first. This upgrade's snapshots are all kept, so it keeps the one
# from before its first hop for as long as it runs.
others=0
# shellcheck disable=SC2012 # find cannot sort by time; the operator names every file here, from [a-z0-9.-]
ls -t | while IFS= read -r f; do
	case "$f" in
	"$UPGRADE_PREFIX"*) continue ;;
	*.db) ;;
	*) continue ;;
	esac
	others=$((others + 1))
	if [ "$others" -gt "$KEEP_OTHERS" ]; then
		echo "Removing old etcd snapshot $f"
		rm -f -- "$f"
	fi
done

# shellcheck disable=SC2046 # split into fields on purpose
set -- $(ls -ln -- "$ETCD_DB")
db_kib=$(($5 / 1024 + 1))
# shellcheck disable=SC2046
set -- $(df -Pk . | tail -n 1)
total_kib=$2
avail_kib=$4

keep_kib=$((total_kib * MIN_FREE_PERCENT / 100))
if [ "$keep_kib" -lt "$MIN_FREE_KIB" ]; then
	keep_kib=$MIN_FREE_KIB
fi
if [ "$avail_kib" -lt $((db_kib + keep_kib)) ]; then
	echo "Not enough disk space for an etcd snapshot in $SNAPSHOT_DIR: it needs $((db_kib / 1024)) MiB" \
		"and $((keep_kib / 1024)) MiB must stay free, but only $((avail_kib / 1024)) MiB is free"
	exit 1
fi
echo "Room for a $((db_kib / 1024)) MiB etcd snapshot: $((avail_kib / 1024)) MiB free"
