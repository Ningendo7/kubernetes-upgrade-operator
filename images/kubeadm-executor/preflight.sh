#!/bin/sh
set -eu

: "${TARGET_VERSION:?TARGET_VERSION must be set}"
: "${PREFLIGHT_MODE:?PREFLIGHT_MODE must be set (apply or node)}"
# Runs the target kubeadm's own preflight checks on this node, so a node
# that would refuse the upgrade is found before any node is touched. On a
# control-plane node it also pulls the target control-plane images (see
# the end); that adds images and changes nothing else. PREFLIGHT_MODE matches the kubeadm command the upgrade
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
# Set only on a control-plane node: the ClusterConfiguration from the
# cluster's kubeadm-config, from which the target control-plane images are
# listed and pulled (see below), and how long pulling them may take.
export CLUSTER_CONFIGURATION="${CLUSTER_CONFIGURATION:-}"
export IMAGE_PULL_BUDGET_SECONDS="${IMAGE_PULL_BUDGET_SECONDS:-360}"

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

# The upgrade pulls the target control-plane images on each control-plane
# node only when it reaches that node, after earlier ones already run the
# target. A node that cannot pull them, from a full disk or its own
# registry, mirror or proxy settings, would then stop the upgrade with the
# control plane split across versions. So they are pulled here, before any
# node is touched. They are listed by the target kubeadm from the cluster
# ClusterConfiguration at the target version, so a custom image
# repository or etcd image is pulled from where the upgrade will pull it,
# and through the container runtime, with its registry settings, as the
# kubelet pulls them. An image already present is not pulled again, as
# kubeadm does by default, so images loaded by hand without a registry
# pass. This adds images and changes nothing else on the node. Ignoring the
# ImagePull check turns a failure into a warning, as it does for kubeadm.
[ -n "${CLUSTER_CONFIGURATION}" ] || exit 0

printf "%s\n" "${CLUSTER_CONFIGURATION}" |
  sed "s/^kubernetesVersion: .*/kubernetesVersion: ${TARGET_VERSION}/" > "${WORKDIR}/cluster.yaml"
if ! IMAGES="$("${KUBEADM}" config images list --config "${WORKDIR}/cluster.yaml" 2>"${WORKDIR}/list.err")"; then
  echo "could not list the control-plane images of ${TARGET_VERSION}:" >&2
  tail -n 5 "${WORKDIR}/list.err" >&2
  exit 1
fi
if ! printf "%s\n" "${IMAGES}" | grep -q "/kube-apiserver:${TARGET_VERSION}$"; then
  echo "the images listed for ${TARGET_VERSION} are not those of ${TARGET_VERSION}: ${IMAGES}" >&2
  exit 1
fi
if ! command -v crictl >/dev/null 2>&1; then
  echo "crictl, which kubeadm needs, is not installed" >&2
  exit 1
fi
# The runtime the kubelet uses, where kubeadm recorded it; without one,
# crictl finds it by itself.
ENDPOINT="$(sed -n "s/^containerRuntimeEndpoint: *//p" /var/lib/kubelet/config.yaml 2>/dev/null | tr -d "\"")"
if [ -z "${ENDPOINT}" ]; then
  ENDPOINT="$(sed -n "s/.*--container-runtime-endpoint=\([^ \"]*\).*/\1/p" /var/lib/kubelet/kubeadm-flags.env 2>/dev/null)"
fi
CRI_FLAG=""
[ -z "${ENDPOINT}" ] || CRI_FLAG="--runtime-endpoint=${ENDPOINT}"

# Each pull is tried 3 times, 5 seconds apart, and all of them together
# stop at the budget, so a stalled registry fails this Job with a reason
# before its deadline.
PULL_DEADLINE=$(( $(date +%s) + IMAGE_PULL_BUDGET_SECONDS ))
pull_image() {
  attempt=1
  while :; do
    left=$(( PULL_DEADLINE - $(date +%s) ))
    if [ "${left}" -le 0 ]; then
      echo "no time left of the ${IMAGE_PULL_BUDGET_SECONDS}s for pulling images" > "${WORKDIR}/pull.err"
      return 1
    fi
    if timeout "${left}" crictl ${CRI_FLAG} pull "$1" >/dev/null 2>"${WORKDIR}/pull.err"; then
      return 0
    fi
    [ -s "${WORKDIR}/pull.err" ] || echo "no answer within the ${IMAGE_PULL_BUDGET_SECONDS}s for pulling images" > "${WORKDIR}/pull.err"
    [ "${attempt}" -lt 3 ] || return 1
    attempt=$((attempt + 1))
    sleep 5
  done
}
case ",$(printf "%s" "${KUBEADM_IGNORE_PREFLIGHT_ERRORS}" | tr "[:upper:]" "[:lower:]")," in
  *,imagepull,*) PULL_IGNORED=true ;;
  *) PULL_IGNORED=false ;;
esac

# Only the end of the output reaches the upgrade status, cut short, so a
# failure ends with one line that names the first image and why it failed,
# without the wrapping crictl adds around the runtime error.
TOTAL=0
FAILED=0
FIRST=""
for image in ${IMAGES}; do
  TOTAL=$((TOTAL + 1))
  if crictl ${CRI_FLAG} inspecti "${image}" >/dev/null 2>&1; then
    echo "${image} is already present"
    continue
  fi
  echo "pulling ${image}"
  if pull_image "${image}"; then
    continue
  fi
  reason="$(grep -v "^ *$" "${WORKDIR}/pull.err" | tail -1 | sed \
    -e "s/^time=\"[^\"]*\" level=[a-z]* msg=\"//" -e "s/\"\$//" -e "s/\\\\\"/\"/g" \
    -e "s/^pulling image: //" -e "s/^failed to pull and unpack image \"[^\"]*\": //")"
  if [ "${PULL_IGNORED}" = "true" ]; then
    echo "[WARNING ImagePull]: failed to pull image ${image}: ${reason}"
    continue
  fi
  echo "failed to pull image ${image}: ${reason}" >&2
  FAILED=$((FAILED + 1))
  [ -n "${FIRST}" ] || FIRST="${image}: ${reason}"
done
if [ "${FAILED}" -gt 0 ]; then
  echo "[ERROR ImagePull]: ${FAILED} of ${TOTAL} control-plane images of ${TARGET_VERSION} could not be pulled; ${FIRST}" >&2
  exit 1
fi
echo "control-plane images of ${TARGET_VERSION} present on $(hostname)"
'
