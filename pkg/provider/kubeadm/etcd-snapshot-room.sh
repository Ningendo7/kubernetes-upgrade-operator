#!/bin/sh
# Makes room for an etcd snapshot in SNAPSHOT_DIR before etcdctl writes
# it there, and fails when the node does not have the room for both it and
# the copy of etcd's data kubeadm makes when it upgrades the node. Runs
# before the snapshot in the same pod (see buildEtcdSnapshotJob), from the
# executor image.
#
# kubeadm upgrade apply and kubeadm upgrade node copy etcd's whole data
# directory to /etc/kubernetes/tmp/kubeadm-backup-etcd-<time> before they
# touch etcd, whether or not etcd's version changes, and keep the copy. A
# control-plane node's etcd, its snapshots and /etc/kubernetes usually
# share one filesystem, so an upgrade writes two copies of etcd there.
#
# Once the filesystem runs low the node goes wrong before it is full: by
# default the kubelet deletes unused images once 85% of it is used, which
# can take the control-plane images preflight pulled for this upgrade,
# and evicts pods once less than 15% is free when images live on it
# (imagefs.available), or 10% when they do not. etcd stops when it cannot
# write its log. So both copies must leave MIN_FREE_PERCENT of each
# filesystem they go to free, and at least MIN_FREE_KIB.
set -eu

: "${SNAPSHOT_DIR:?SNAPSHOT_DIR must be set}"
# The file name prefix of this upgrade's snapshots, one per hop.
: "${UPGRADE_PREFIX:?UPGRADE_PREFIX must be set}"
# etcd's data directory, mounted read-only only to read its size: a
# snapshot is as large as its database file, and kubeadm's copy as large
# as all of it.
: "${ETCD_DATA:?ETCD_DATA must be set}"
# A directory on the filesystem of /etc/kubernetes, where kubeadm puts its
# copy of etcd's data.
: "${KUBEADM_DIR:?KUBEADM_DIR must be set}"
# How many snapshots of other upgrades to keep beside this one's.
KEEP_OTHERS="${KEEP_OTHERS:-2}"
MIN_FREE_KIB="${MIN_FREE_KIB:-2097152}"
MIN_FREE_PERCENT="${MIN_FREE_PERCENT:-20}"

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
set -- $(ls -ln -- "$ETCD_DATA/member/snap/db")
snapshot_kib=$(($5 / 1024 + 1))
# shellcheck disable=SC2046
set -- $(du -sk -- "$ETCD_DATA")
backup_kib=$1

# fits DIR NEEDED_KIB WHAT: fails, saying why, unless writing NEEDED_KIB
# to DIR's filesystem leaves enough of it free.
fits() {
	# shellcheck disable=SC2046
	set -- "$1" "$2" "$3" $(df -Pk -- "$1" | tail -n 1)
	total_kib=$5
	avail_kib=$7
	keep_kib=$((total_kib * MIN_FREE_PERCENT / 100))
	if [ "$keep_kib" -lt "$MIN_FREE_KIB" ]; then
		keep_kib=$MIN_FREE_KIB
	fi
	if [ "$avail_kib" -lt $(($2 + keep_kib)) ]; then
		echo "Not enough disk space to upgrade this control-plane node: $3 needs $(($2 / 1024)) MiB" \
			"on the filesystem of $1, and $((keep_kib / 1024)) MiB of it must stay free, but only" \
			"$((avail_kib / 1024)) MiB is free. kubeadm keeps a copy of etcd's data from each earlier" \
			"upgrade in /etc/kubernetes/tmp/kubeadm-backup-etcd-*, which can go once it is not needed." \
			"Both the snapshot and that copy are as large as etcd's database file, free space in it included," \
			"so when etcdctl endpoint status shows it much larger than the size in use, defragmenting" \
			"each member in turn shrinks them"
		exit 1
	fi
	echo "Room for $3 ($(($2 / 1024)) MiB) on the filesystem of $1: $((avail_kib / 1024)) MiB free"
}

# filesystem DIR: the filesystem DIR is on, as df names it. Two that share
# a name, such as two tmpfs, count as one, which asks for more room than
# needed, never less.
filesystem() {
	# shellcheck disable=SC2046
	set -- $(df -Pk -- "$1" | tail -n 1)
	echo "$1"
}

snapshot="the etcd snapshot"
backup="kubeadm's copy of etcd's data"
if [ "$(filesystem "$SNAPSHOT_DIR")" = "$(filesystem "$KUBEADM_DIR")" ]; then
	fits "$SNAPSHOT_DIR" $((snapshot_kib + backup_kib)) "$snapshot with $backup"
else
	fits "$SNAPSHOT_DIR" "$snapshot_kib" "$snapshot"
	fits "$KUBEADM_DIR" "$backup_kib" "$backup"
fi
