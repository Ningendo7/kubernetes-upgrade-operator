#!/bin/sh
set -eu

: "${ETCD_VERSION:?ETCD_VERSION must be set}"

export ETCD_VERSION
# Pinned etcdctl tarball checksum from the manager (see pkg/checksums).
# Empty means not pinned - only valid with ALLOW_UNPINNED_CHECKSUMS=true.
export ETCDCTL_SHA256="${ETCDCTL_SHA256:-}"
export ALLOW_UNPINNED_CHECKSUMS="${ALLOW_UNPINNED_CHECKSUMS:-false}"

# Everything from here on runs against the HOST's own namespaces - its own
# filesystem (for etcd's client certs) and network (for etcd's own client
# port), not this container's. Only --mount --net --pid are needed: this
# check touches no other host subsystem. The body is single-quoted so the
# host's shell expands it, from the variables exported above.
# shellcheck disable=SC2016
exec nsenter --target 1 --mount --net --pid -- /bin/sh -c '
set -eu

# Every download gives up on a connection after 20 seconds and on a
# transfer that stays under 1 KB/s for a minute, and is retried 3 times,
# so a stalled server fails the step with the reason from curl instead of
# holding the Job until its deadline. The whole transfer has no limit, so
# a large file on a slow link still finishes.
fetch() { curl -fsSL --connect-timeout 20 --speed-limit 1024 --speed-time 60 --retry 3 --retry-delay 5 --retry-connrefused "$@"; }

case "$(uname -m)" in
  x86_64)  ARCH=amd64 ;;
  aarch64) ARCH=arm64 ;;
  *) echo "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac

BASE_URL="${ETCD_RELEASE_BASE_URL:-https://github.com/etcd-io/etcd/releases/download}"
TARBALL="etcd-${ETCD_VERSION}-linux-${ARCH}.tar.gz"

# etcdctl is run from here, so not from /tmp: hardened hosts mount it
# noexec. /var/lib holds the kubelet and containerd state, so it allows
# exec.
STATE_DIR=/var/lib/kubernetes-upgrade-operator
mkdir -p "${STATE_DIR}"
WORKDIR="$(mktemp -d "${STATE_DIR}/etcdctl.XXXXXX")"
trap "rm -rf ${WORKDIR}; rmdir ${STATE_DIR} 2>/dev/null || true" EXIT

echo "fetching etcdctl ${ETCD_VERSION} for linux/${ARCH}"
fetch -o "${WORKDIR}/etcd.tar.gz" "${BASE_URL}/${ETCD_VERSION}/${TARBALL}"

EXPECTED_SHA="${ETCDCTL_SHA256}"
if [ -z "${EXPECTED_SHA}" ]; then
  if [ "${ALLOW_UNPINNED_CHECKSUMS}" != "true" ]; then
    echo "no pinned checksum for etcdctl ${ETCD_VERSION}; refusing an unverifiable fetch" >&2
    exit 1
  fi
  echo "WARNING: etcdctl ${ETCD_VERSION} is not pinned; falling back to the SHA256SUMS served alongside the release" >&2
  fetch -o "${WORKDIR}/etcd.sha256sums" "${BASE_URL}/${ETCD_VERSION}/SHA256SUMS"
  EXPECTED_SHA="$(grep " ${TARBALL}\$" "${WORKDIR}/etcd.sha256sums" | awk "{print \$1}")"
  rm -f "${WORKDIR}/etcd.sha256sums"
fi
if [ -z "${EXPECTED_SHA}" ]; then
  echo "could not determine a checksum for ${TARBALL}" >&2
  exit 1
fi
echo "${EXPECTED_SHA}  ${WORKDIR}/etcd.tar.gz" | sha256sum -c -

mkdir -p "${WORKDIR}/bin"
tar --no-same-owner -xzf "${WORKDIR}/etcd.tar.gz" -C "${WORKDIR}/bin" --strip-components=1 "etcd-${ETCD_VERSION}-linux-${ARCH}/etcdctl"
chmod 0755 "${WORKDIR}/bin/etcdctl"

# Deliberately this nodes OWN local member only - never --cluster
# cross-discovery from a single node, which would make the whole quorum
# determination only as reliable as whichever one node answered it. The
# caller checks every control-plane nodes own member this same way and
# computes majority itself, mirroring the apiserver-proxy healthz check.
ETCDCTL_API=3 "${WORKDIR}/bin/etcdctl" \
  --endpoints=https://127.0.0.1:2379 \
  --cacert=/etc/kubernetes/pki/etcd/ca.crt \
  --cert=/etc/kubernetes/pki/etcd/healthcheck-client.crt \
  --key=/etc/kubernetes/pki/etcd/healthcheck-client.key \
  endpoint health
'
