#!/bin/sh
set -eu

: "${TARGET_VERSION:?TARGET_VERSION must be set}"
: "${PREFLIGHT_MODE:?PREFLIGHT_MODE must be set (apply or node)}"
# Runs the target kubeadm's own preflight checks on this node and changes
# nothing, so a node that would refuse the upgrade is found before any
# node is touched. PREFLIGHT_MODE matches the kubeadm command the upgrade
# will run here: "apply" on the first control-plane node of a hop, "node"
# everywhere else. The two run different checks.
case "${PREFLIGHT_MODE}" in
         apply|node) ;;
         *) echo "PREFLIGHT_MODE must be 'apply' or 'node', got ${PREFLIGHT_MODE}" >&2; exit 1 ;;
esac

export TARGET_VERSION PREFLIGHT_MODE
# Same pinned-checksum rules as upgrade.sh (see pkg/checksums).
export KUBEADM_SHA256="${KUBEADM_SHA256:-}"
export ALLOW_UNPINNED_CHECKSUMS="${ALLOW_UNPINNED_CHECKSUMS:-false}"
# Checks the cluster admin chose to ignore, the same ones upgrade.sh
# ignores, so preflight passes exactly when the upgrade's checks will.
export KUBEADM_IGNORE_PREFLIGHT_ERRORS="${KUBEADM_IGNORE_PREFLIGHT_ERRORS:-}"

# Runs against the host's own namespaces, as the upgrade does, so the
# checks see the same host the upgrade will. The body is single-quoted so
# the host's shell expands it, from the variables exported above.
# shellcheck disable=SC2016
exec nsenter --target 1 --mount --uts --ipc --net --pid -- /bin/sh -c '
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

BASE_URL="${KUBEADM_RELEASE_BASE_URL:-https://dl.k8s.io/release}"

# The target kubeadm goes in a private temporary directory, never over the
# installed one: this Job must leave the node as it found it. Not under
# /tmp: hardened hosts mount it noexec, and kubeadm is run from here.
# /var/lib holds the kubelet and containerd state, so it allows exec.
STATE_DIR=/var/lib/kubernetes-upgrade-operator
mkdir -p "${STATE_DIR}"
WORKDIR="$(mktemp -d "${STATE_DIR}/preflight.XXXXXX")"
trap "rm -rf ${WORKDIR}; rmdir ${STATE_DIR} 2>/dev/null || true" EXIT
KUBEADM="${WORKDIR}/kubeadm"

echo "fetching kubeadm ${TARGET_VERSION} for linux/${ARCH}"
fetch -o "${KUBEADM}" "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubeadm"
EXPECTED_KUBEADM_SHA="${KUBEADM_SHA256}"
if [ -z "${EXPECTED_KUBEADM_SHA}" ]; then
  if [ "${ALLOW_UNPINNED_CHECKSUMS}" != "true" ]; then
    echo "no pinned checksum for kubeadm ${TARGET_VERSION}; refusing an unverifiable fetch" >&2
    exit 1
  fi
  echo "WARNING: kubeadm ${TARGET_VERSION} is not in the pinned checksum table; falling back to the checksum served alongside the binary" >&2
  EXPECTED_KUBEADM_SHA="$(fetch "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubeadm.sha256")"
fi
echo "${EXPECTED_KUBEADM_SHA}  ${KUBEADM}" | sha256sum -c -
chmod 0755 "${KUBEADM}"

# Dry runs print every object they would touch, thousands of lines, so the
# output is kept aside and only its end shown when the checks fail. That
# end is also what becomes the termination message of the Job.
OUT="${WORKDIR}/output"
if [ "${PREFLIGHT_MODE}" = "apply" ]; then
  if "${KUBEADM}" upgrade apply phase --help 2>&1 | grep -q "kubeadm upgrade apply phase"; then
    # --dry-run skips the image pull and only simulates the temporary Job
    # the cluster health check would create.
    set -- upgrade apply phase preflight "${TARGET_VERSION}" --dry-run
  else
    # Before v1.32, upgrade apply had no phases. A full dry run runs the
    # same preflight and version checks and changes nothing.
    set -- upgrade apply "${TARGET_VERSION}" --dry-run --yes
  fi
else
  if "${KUBEADM}" upgrade node phase preflight --help 2>&1 | grep -q -- "--config"; then
    # upgrade node has no --dry-run flag; this setting does the same and
    # skips the image pull on control-plane nodes.
    printf "apiVersion: kubeadm.k8s.io/v1beta4\nkind: UpgradeConfiguration\nnode:\n  dryRun: true\n" > "${WORKDIR}/config.yaml"
    set -- upgrade node phase preflight --config "${WORKDIR}/config.yaml"
  else
    # Before v1.32 the phase takes no config. Its one side effect is that a
    # control-plane node pre-pulls the target images, which the upgrade
    # pulls anyway.
    set -- upgrade node phase preflight
  fi
fi
if [ -n "${KUBEADM_IGNORE_PREFLIGHT_ERRORS}" ]; then
  set -- "$@" "--ignore-preflight-errors=${KUBEADM_IGNORE_PREFLIGHT_ERRORS}"
fi

if ! "${KUBEADM}" "$@" >"${OUT}" 2>&1; then
  echo "kubeadm ${TARGET_VERSION} preflight (${PREFLIGHT_MODE}) failed on $(hostname):" >&2
  tail -n 40 "${OUT}" >&2
  exit 1
fi
echo "kubeadm ${TARGET_VERSION} preflight (${PREFLIGHT_MODE}) passed on $(hostname)"
'
