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
export KUBELET_DEB_SHA256="${KUBELET_DEB_SHA256:-}"
export KUBEADM_DEB_SHA256="${KUBEADM_DEB_SHA256:-}"
export KUBECTL_DEB_SHA256="${KUBECTL_DEB_SHA256:-}"
export ALLOW_UNPINNED_CHECKSUMS="${ALLOW_UNPINNED_CHECKSUMS:-false}"
# Checks the cluster admin chose to ignore, the same ones upgrade.sh
# ignores, so preflight passes exactly when the upgrade's checks will.
export KUBEADM_IGNORE_PREFLIGHT_ERRORS="${KUBEADM_IGNORE_PREFLIGHT_ERRORS:-}"
# The directory of kubeadm patches the upgrade passes to kubeadm (see
# SetKubeadmPatchesDir); empty when none is set.
export KUBEADM_PATCHES_DIR="${KUBEADM_PATCHES_DIR:-}"
# Set only on a control-plane node: the ClusterConfiguration from the
# cluster's kubeadm-config, from which the target control-plane images are
# listed and pulled (see below), and how long pulling them may take.
export CLUSTER_CONFIGURATION="${CLUSTER_CONFIGURATION:-}"
export IMAGE_PULL_BUDGET_SECONDS="${IMAGE_PULL_BUDGET_SECONDS:-360}"
# How long, on a control-plane node, a certificate the upgrade renews and
# one it does not (a CA, or one an external CA issued) must still last; see
# the certificate check below.
export CERT_RENEWED_MARGIN_SECONDS="${CERT_RENEWED_MARGIN_SECONDS:-86400}"
export CERT_KEPT_MARGIN_SECONDS="${CERT_KEPT_MARGIN_SECONDS:-2592000}"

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

# kubelet_unit_binary prints the file the kubelet systemd unit runs, with
# links resolved. It is the one to replace and to ask for its version: the
# first kubelet on PATH can be another, such as a copy left in
# /usr/local/bin, and replacing that would leave the unit running the old
# one. A unit that runs no kubelet, such as one started through a shell,
# is refused, so nothing else is ever replaced.
kubelet_unit_binary() {
  unit_bin="$(systemctl show -p ExecStart --value kubelet 2>/dev/null |
    sed -n "s/^{ path=\([^ ;]*\) ;.*/\1/p" | head -1)"
  if [ -z "${unit_bin}" ]; then
    echo "could not read from systemd which file the kubelet unit on $(hostname) runs" >&2
    return 1
  fi
  unit_bin="$(readlink -f "${unit_bin}")"
  case "$("${unit_bin}" --version 2>/dev/null)" in
    "Kubernetes v"*) echo "${unit_bin}" ;;
    *) echo "the kubelet unit on $(hostname) runs ${unit_bin}, which is not a kubelet" >&2; return 1 ;;
  esac
}

# kube_deb_repo prints the Kubernetes package repository the KUBE_VERSION
# packages come from. The repository is per minor version, so one setting
# serves every hop of an upgrade through the {minor} placeholder. The
# default is a variable of its own: inside ${...:-default} the shell would
# end the default at the brace that closes {minor}.
kube_deb_repo() {
  deb_repo_default="https://pkgs.k8s.io/core:/stable:/{minor}/deb"
  printf "%s" "${KUBE_DEB_REPO_BASE_URL:-${deb_repo_default}}" |
    sed "s|{minor}|v$(printf "%s" "${KUBE_VERSION}" | cut -d. -f1,2)|g"
}

# kube_deb_field prints the field $2 of the KUBE_VERSION package named $1
# for ARCH from the repository index on stdin, and fails if the index has
# no such package.
kube_deb_field() {
  awk -v pkg="$1" -v arch="${ARCH}" -v ver="${KUBE_VERSION}-" -v field="$2" "
    BEGIN { RS=\"\"; FS=\"\n\" }
    {
      p=\"\"; a=\"\"; v=\"\"; f=\"\"
      for (i=1;i<=NF;i++) {
        if (\$i ~ /^Package: /)                { p=substr(\$i, 10) }
        else if (\$i ~ /^Architecture: /)      { a=substr(\$i, 15) }
        else if (\$i ~ /^Version: /)           { v=substr(\$i, 10) }
        if (index(\$i, field \": \") == 1)      { f=substr(\$i, length(field)+3) }
      }
      if (p==pkg && a==arch && index(v, ver)==1) { print f; found=1; exit }
    }
    END { exit !found }
  "
}

# kube_deb_index prints the index of the Kubernetes package repository,
# fetched once per run.
kube_deb_index() {
  if [ ! -f "${WORKDIR}/kube-packages" ]; then
    fetch -o "${WORKDIR}/kube-packages.part" "$(kube_deb_repo)/Packages"
    mv "${WORKDIR}/kube-packages.part" "${WORKDIR}/kube-packages"
  fi
  cat "${WORKDIR}/kube-packages"
}

# owned_by_dpkg reports whether a package dpkg installed owns the file.
owned_by_dpkg() {
  command -v dpkg >/dev/null 2>&1 && dpkg -S "$1" >/dev/null 2>&1
}

# deb_at_target reports whether the package named $1 is installed at
# KUBE_VERSION, held or not.
deb_at_target() {
  dpkg-query -W -f="\${Status} \${Version}\n" "$1" 2>/dev/null | grep -qF " installed ${KUBE_VERSION}-"
}

# kubectl_binary prints the kubectl first on PATH, with links resolved, or
# nothing when the node has none. Anything else under that name, such as a
# wrapper around another tool, prints nothing, so it is never replaced.
kubectl_binary() {
  kubectl_bin="$(command -v kubectl 2>/dev/null)" || return 0
  kubectl_bin="$(readlink -f "${kubectl_bin}")"
  case "$("${kubectl_bin}" version --client 2>/dev/null)" in
    "Client Version: v"*) echo "${kubectl_bin}" ;;
  esac
}

# dep_names reads a Depends field on stdin and prints one package name per
# line, without version constraints or architecture qualifiers, and only
# the first of any alternatives.
dep_names() {
  tr "," "\n" | sed -e "s/|.*//" -e "s/^ *//" -e "s/[ (:].*//" | grep -v "^$" || true
}

# satisfied reports whether a package, or one that provides it, is
# installed. dpkg -s alone is not enough: it also succeeds for a package
# that was removed but left its configuration files behind.
satisfied() {
  dpkg-query -W -f="\${Status}\n" "$1" 2>/dev/null | grep -q "ok installed$" && return 0
  dpkg-query -W -f="\${Status}|\${Provides}\n" 2>/dev/null | grep " ok installed|" |
    cut -d"|" -f2 | dep_names | grep -qxF "$1"
}

# use_os_archive sets OS_ARCHIVE_BASE_URL and OS_KEYRING to the distro
# archive the missing dependencies of kubelet come from and the keyring
# that signs it, and fails if gpgv or the keyring is missing.
use_os_archive() {
  . /etc/os-release
  case "${ARCH}" in
    amd64) os_archive_default="http://archive.ubuntu.com/ubuntu" ;;
    arm64) os_archive_default="http://ports.ubuntu.com/ubuntu-ports" ;;
  esac
  os_keyring_default=/usr/share/keyrings/ubuntu-archive-keyring.gpg
  if [ "${ID:-}" = "debian" ]; then
    os_archive_default="http://deb.debian.org/debian"
    os_keyring_default=/usr/share/keyrings/debian-archive-keyring.gpg
  fi
  OS_ARCHIVE_BASE_URL="${OS_PACKAGE_ARCHIVE_BASE_URL:-${os_archive_default}}"
  OS_KEYRING="${OS_PACKAGE_ARCHIVE_KEYRING:-${os_keyring_default}}"
  if ! command -v gpgv >/dev/null 2>&1; then
    echo "gpgv is needed to verify ${OS_ARCHIVE_BASE_URL} but is not installed" >&2
    return 1
  fi
  if [ ! -r "${OS_KEYRING}" ]; then
    echo "archive keyring ${OS_KEYRING} not found; set OS_PACKAGE_ARCHIVE_KEYRING to the keyring that signs ${OS_ARCHIVE_BASE_URL}" >&2
    return 1
  fi
}

# verified_os_release fetches the InRelease of the distro archive into the
# directory given, and writes the part its signature covers to Release
# there. It fails unless the keyring vouches for it.
verified_os_release() {
  fetch -o "$1/InRelease" "${OS_ARCHIVE_BASE_URL}/dists/${VERSION_CODENAME}/InRelease"
  gpgv --keyring "${OS_KEYRING}" --output "$1/Release" "$1/InRelease"
}

case "$(uname -m)" in
  x86_64)  ARCH=amd64 ;;
  aarch64) ARCH=arm64 ;;
  *) echo "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac

# check_kube_deb looks up the KUBE_VERSION package named $1 the upgrade
# will install from the Kubernetes package repository: it must be there,
# with the pinned checksum $2 when one is given, and what it depends on and
# the node lacks must come from a distro archive the keyring vouches for.
check_kube_deb() {
  deb_index="$(kube_deb_index)"
  if ! deb_path="$(printf "%s" "${deb_index}" | kube_deb_field "$1" Filename)"; then
    echo "could not find a $1 ${KUBE_VERSION} package for ${ARCH} in $(kube_deb_repo)" >&2
    exit 1
  fi
  index_sha="$(printf "%s" "${deb_index}" | kube_deb_field "$1" SHA256)"
  if [ -n "$2" ] && [ "${index_sha}" != "$2" ]; then
    echo "the $1 ${KUBE_VERSION} package in $(kube_deb_repo) has checksum ${index_sha}, not the pinned $2" >&2
    exit 1
  fi
  fetch -r 0-0 -o /dev/null "$(kube_deb_repo)/${deb_path}"
  missing_deps="$(
    printf "%s" "${deb_index}" | kube_deb_field "$1" Depends | dep_names |
      while read -r dep; do
        satisfied "$dep" || echo "$dep"
      done
  )"
  if [ -n "${missing_deps}" ]; then
    echo "$1 ${KUBE_VERSION} needs packages $(hostname) lacks:" ${missing_deps}
    use_os_archive
    verified_os_release "${WORKDIR}"
  fi
}

# replaceable fails unless the upgrade can write the file $2, $1 by name,
# where it is.
replaceable() {
  if [ ! -w "$(dirname "$2")" ]; then
    echo "$1 on $(hostname) is in $(dirname "$2"), which cannot be written, so the upgrade cannot replace it" >&2
    exit 1
  fi
}

BASE_URL="${KUBEADM_RELEASE_BASE_URL:-https://dl.k8s.io/release}"

# The node checks below need no kubeadm, so they run first.
#
# The kubelet is replaced the way it was installed (see upgrade.sh). One an
# rpm owns cannot be upgraded yet: the repository the kubeadm docs set up
# excludes it from dnf and serves one minor version, so the upgrade would
# run kubeadm on the node and then fail to install its kubelet, leaving it
# half upgraded. This cannot be ignored.
KUBELET_BIN="$(kubelet_unit_binary)"
if ! owned_by_dpkg "${KUBELET_BIN}" &&
  command -v rpm >/dev/null 2>&1 && KUBELET_RPM="$(rpm -qf "${KUBELET_BIN}" 2>/dev/null)"; then
  echo "the kubelet on $(hostname) is installed from the rpm package ${KUBELET_RPM}, which this operator cannot upgrade yet; leave its node group out of the upgrade, or upgrade it by hand" >&2
  exit 1
fi

# kubeadm applies patches only when it is given them. Upgrading a node set
# up with patches without them writes its static Pod manifests and kubelet
# configuration again from the cluster configuration alone, so whatever
# the patches changed is lost. The upgrade passes KUBEADM_PATCHES_DIR to
# kubeadm; with it unset, a node with patches where kubeadm keeps them by
# convention is refused, unless the KubeadmPatches check is ignored. Only
# files kubeadm would apply count: those directly in the directory, named
# after something it patches, in JSON or YAML.
if [ -z "${KUBEADM_PATCHES_DIR}" ]; then
  PATCHES="$(find /etc/kubernetes/patches -mindepth 1 -maxdepth 1 -type f 2>/dev/null | sed "s|.*/||" |
    grep -E "^(etcd|kube-apiserver|kube-controller-manager|kube-scheduler|kubeletconfiguration|corednsdeployment).*[.](json|yaml)$" |
    sort | tr "\n" " ")"
  if [ -n "${PATCHES}" ]; then
    # The fix comes first, so a long list is what a shortened message loses.
    PATCHES_PROBLEM="set KUBEADM_PATCHES_DIR=/etc/kubernetes/patches on the manager, or kubeadm upgrade drops the kubeadm patches on $(hostname): ${PATCHES% }"
    case ",$(printf "%s" "${KUBEADM_IGNORE_PREFLIGHT_ERRORS}" | tr "[:upper:]" "[:lower:]")," in
      *,kubeadmpatches,*) echo "[WARNING KubeadmPatches]: ${PATCHES_PROBLEM}" ;;
      *) echo "[ERROR KubeadmPatches]: ${PATCHES_PROBLEM}" >&2; exit 1 ;;
    esac
  fi
fi

# The target kubeadm goes in a private temporary directory, never over the
# installed one: this Job must leave the node as it found it. Not under
# /tmp: hardened hosts mount it noexec, and kubeadm is run from here.
# /var/lib holds the kubelet and containerd state, so it allows exec.
STATE_DIR=/var/lib/kubernetes-upgrade-operator
mkdir -p "${STATE_DIR}"
WORKDIR="$(mktemp -d "${STATE_DIR}/preflight.XXXXXX")"
trap "rm -rf ${WORKDIR}; rmdir ${STATE_DIR} 2>/dev/null || true" EXIT
KUBEADM="${WORKDIR}/kubeadm"

# What the upgrade installs, and where: the kubelet, kubeadm and kubectl,
# each the way it was installed (see upgrade.sh). Found missing only by the
# upgrade, the node would already be cordoned and drained, and on a
# control-plane node kubeadm would already have upgraded its components.
# So what the upgrade fetches is looked up here from the same sources: the
# release binary for one no package owns, or for one dpkg owns, its
# package in the Kubernetes repository, and when that package needs some
# the node lacks, the signed distro archive they come from. The kubeadm
# binary is fetched in full below, so it needs no lookup. Only the first
# byte of a download is fetched, to show it is there. The directories they
# are replaced in must be writable, which they are not on a host whose
# /usr is read-only.
KUBE_VERSION="${TARGET_VERSION#v}"
CURRENT_KUBELET="$("${KUBELET_BIN}" --version | awk "{print \$2}")"
if [ "${CURRENT_KUBELET#v}" != "${KUBE_VERSION}" ]; then
  replaceable "the kubelet" "${KUBELET_BIN}"
  if owned_by_dpkg "${KUBELET_BIN}"; then
    check_kube_deb kubelet "${KUBELET_DEB_SHA256}"
  else
    fetch -r 0-0 -o /dev/null "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubelet"
  fi
fi
KUBEADM_BIN="$(command -v kubeadm || echo /usr/bin/kubeadm)"
if owned_by_dpkg "${KUBEADM_BIN}"; then
  if ! deb_at_target kubeadm; then
    replaceable kubeadm "${KUBEADM_BIN}"
    check_kube_deb kubeadm "${KUBEADM_DEB_SHA256}"
  fi
elif ! { [ -n "${KUBEADM_SHA256}" ] && echo "${KUBEADM_SHA256}  ${KUBEADM_BIN}" | sha256sum -c - >/dev/null 2>&1; }; then
  replaceable kubeadm "${KUBEADM_BIN}"
fi
KUBECTL_BIN="$(kubectl_binary)"
if [ -n "${KUBECTL_BIN}" ]; then
  if owned_by_dpkg "${KUBECTL_BIN}"; then
    if ! deb_at_target kubectl; then
      replaceable kubectl "${KUBECTL_BIN}"
      check_kube_deb kubectl "${KUBECTL_DEB_SHA256}"
    fi
  elif [ "$("${KUBECTL_BIN}" version --client | sed -n "s/^Client Version: //p")" != "v${KUBE_VERSION}" ] &&
    ! { command -v rpm >/dev/null 2>&1 && rpm -qf "${KUBECTL_BIN}" >/dev/null 2>&1; }; then
    replaceable kubectl "${KUBECTL_BIN}"
    fetch -r 0-0 -o /dev/null "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubectl"
  fi
fi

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

# The rest checks a control-plane node only, the one kind given the
# cluster ClusterConfiguration, which the target kubeadm reads below at the
# target version.
[ -n "${CLUSTER_CONFIGURATION}" ] || exit 0

printf "%s\n" "${CLUSTER_CONFIGURATION}" |
  sed "s/^kubernetesVersion: .*/kubernetesVersion: ${TARGET_VERSION}/" > "${WORKDIR}/cluster.yaml"

# Certificates. kubeadm renews the certificates it issued on a node when it
# upgrades that node, but never a CA, nor a certificate an external CA
# issued. The target kubeadm lists them all with the seconds each has left,
# from the certificatesDir of the cluster configuration.
#  - One that has expired fails the check. kubeadm upgrade reaches the API
#    server with admin.conf before it renews anything, and a component
#    whose certificate has expired is failing already.
#  - One the upgrade renews must last CERT_RENEWED_MARGIN_SECONDS (a day),
#    so it cannot run out before the upgrade reaches its node.
#  - A CA, or a certificate an external CA issued, must last
#    CERT_KEPT_MARGIN_SECONDS (30 days). kubeadm renews certificates for a
#    year even when their CA ends sooner, so they would all stop with it.
# A certificate a node does not have, such as those of an external etcd,
# is left out. Ignoring the CertificateExpiration check turns a failure
# into a warning.
case ",$(printf "%s" "${KUBEADM_IGNORE_PREFLIGHT_ERRORS}" | tr "[:upper:]" "[:lower:]")," in
  *,certificateexpiration,*) CERTS_IGNORED=true ;;
  *) CERTS_IGNORED=false ;;
esac
CERTS_PROBLEM=""
if "${KUBEADM}" certs check-expiration --config "${WORKDIR}/cluster.yaml" -o go-template="\
{{range .certificates}}{{.name}} {{.missing}} {{.externallyManaged}} {{.residualTime}} {{.expirationDate}} renewed
{{end}}{{range .certificateAuthorities}}{{.name}} {{.missing}} {{.externallyManaged}} {{.residualTime}} {{.expirationDate}} ca
{{end}}" >"${WORKDIR}/certs" 2>"${WORKDIR}/certs.err"; then
  EXPIRING=""
  REMEDY=""
  while read -r name missing external left expires kind; do
    [ "${missing}" = "false" ] || continue
    if [ "${kind}" = "ca" ]; then
      margin="${CERT_KEPT_MARGIN_SECONDS}"
      fix="rotate the CA by hand (see Manual Rotation of CA Certificates)"
    elif [ "${external}" = "true" ]; then
      margin="${CERT_KEPT_MARGIN_SECONDS}"
      fix="have the external CA issue new certificates"
    else
      margin="${CERT_RENEWED_MARGIN_SECONDS}"
      fix="renew certificates with kubeadm certs renew all and restart the control-plane static pods"
    fi
    [ "${left}" -lt "${margin}" ] || continue
    if [ "${left}" -le 0 ]; then
      EXPIRING="${EXPIRING:+${EXPIRING}, }${name} expired ${expires}"
    else
      EXPIRING="${EXPIRING:+${EXPIRING}, }${name} expires ${expires}"
    fi
    case "; ${REMEDY}; " in
      *"; ${fix}; "*) ;;
      *) REMEDY="${REMEDY:+${REMEDY}; }${fix}" ;;
    esac
  done < "${WORKDIR}/certs"
  # The fix comes first, so a long list is what a shortened message loses.
  [ -z "${EXPIRING}" ] || CERTS_PROBLEM="Before upgrading, ${REMEDY}: ${EXPIRING}"
else
  # kubeadm ends its errors with a line on how to see the stack trace.
  CERTS_PROBLEM="could not list the certificates and when they expire: $(grep -v -e "^ *$" -e "stack trace" "${WORKDIR}/certs.err" | tail -1 | sed "s/^error: //")"
fi
if [ -n "${CERTS_PROBLEM}" ]; then
  if [ "${CERTS_IGNORED}" = "true" ]; then
    echo "[WARNING CertificateExpiration]: ${CERTS_PROBLEM}"
  else
    echo "[ERROR CertificateExpiration]: ${CERTS_PROBLEM}" >&2
    exit 1
  fi
else
  echo "certificates on $(hostname) last long enough for the upgrade"
fi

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
