#!/bin/sh
set -eu

: "${TARGET_VERSION:?TARGET_VERSION must be set}"
: "${UPGRADE_MODE:?UPGRADE_MODE must be set (apply, node or none)}"
# UPGRADE_MODE picks the kubeadm step: "apply" (the first control-plane
# node of a hop), "node" (every other node) or "none" (skip kubeadm).
# UPGRADE_KUBELET=false stops after the kubeadm step. A control-plane node
# runs twice per hop, first kubeadm only and later the kubelet only, so
# that no kubelet is upgraded while any API server is still older.
UPGRADE_KUBELET="${UPGRADE_KUBELET:-true}"

case "${UPGRADE_MODE}" in
         apply|node|none) ;;
         *) echo "UPGRADE_MODE must be 'apply', 'node' or 'none', got ${UPGRADE_MODE}" >&2; exit 1 ;;
esac
case "${UPGRADE_KUBELET}" in
         true|false) ;;
         *) echo "UPGRADE_KUBELET must be 'true' or 'false', got ${UPGRADE_KUBELET}" >&2; exit 1 ;;
esac
if [ "${UPGRADE_MODE}" = "none" ] && [ "${UPGRADE_KUBELET}" = "false" ]; then
  echo "UPGRADE_MODE=none with UPGRADE_KUBELET=false leaves nothing to do" >&2
  exit 1
fi

export TARGET_VERSION UPGRADE_MODE UPGRADE_KUBELET
# The manager passes pinned SHA-256 values for the artifacts fetched below
# (see pkg/checksums). Empty means "not pinned" - only allowed when
# ALLOW_UNPINNED_CHECKSUMS=true, in which case we fall back to a checksum
# fetched alongside the artifact, which is an integrity check only, not an
# authenticity one (see SECURITY.md).
export KUBEADM_SHA256="${KUBEADM_SHA256:-}"
export KUBELET_SHA256="${KUBELET_SHA256:-}"
export KUBELET_DEB_SHA256="${KUBELET_DEB_SHA256:-}"
export ALLOW_UNPINNED_CHECKSUMS="${ALLOW_UNPINNED_CHECKSUMS:-false}"
# Comma-separated kubeadm preflight checks the cluster admin chose to
# ignore on every node (see SetIgnorePreflightErrors); empty ignores none.
export KUBEADM_IGNORE_PREFLIGHT_ERRORS="${KUBEADM_IGNORE_PREFLIGHT_ERRORS:-}"
# The directory of kubeadm patches the cluster was set up with (see
# SetKubeadmPatchesDir), passed to kubeadm upgrade where this node has it.
export KUBEADM_PATCHES_DIR="${KUBEADM_PATCHES_DIR:-}"
# The exit code the upgrade Job's podFailurePolicy fails the Job on at once,
# instead of retrying (see run_kubeadm).
export KUBEADM_ROLLED_BACK_EXIT="${KUBEADM_ROLLED_BACK_EXIT:?KUBEADM_ROLLED_BACK_EXIT must be set}"

# Everything from here on runs against the HOST's own namespaces - its own
# filesystem, network, and binaries (curl, apt-get/dnf, kubeadm, systemctl),
# not this container's. That's deliberate: it's the closest equivalent to
# an admin SSH'd into the machine running these commands by hand. The body
# is single-quoted so the host's shell expands it, from the variables
# exported above.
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

# kubelet_deb_repo prints the Kubernetes package repository the kubelet
# KUBE_VERSION package comes from. The repository is per minor version, so
# one setting serves every hop of an upgrade through the {minor}
# placeholder. The default is a variable of its own: inside
# ${...:-default} the shell would end the default at the brace that
# closes {minor}.
kubelet_deb_repo() {
  deb_repo_default="https://pkgs.k8s.io/core:/stable:/{minor}/deb"
  printf "%s" "${KUBE_DEB_REPO_BASE_URL:-${deb_repo_default}}" |
    sed "s|{minor}|v$(printf "%s" "${KUBE_VERSION}" | cut -d. -f1,2)|g"
}

# kubelet_deb_field prints a field of the kubelet KUBE_VERSION package for
# ARCH from the repository index on stdin, and fails if the index has no
# such package.
kubelet_deb_field() {
  awk -v arch="${ARCH}" -v ver="${KUBE_VERSION}-" -v field="$1" "
    BEGIN { RS=\"\"; FS=\"\n\" }
    {
      p=\"\"; a=\"\"; v=\"\"; f=\"\"
      for (i=1;i<=NF;i++) {
        if (\$i ~ /^Package: /)                { p=substr(\$i, 10) }
        else if (\$i ~ /^Architecture: /)      { a=substr(\$i, 15) }
        else if (\$i ~ /^Version: /)           { v=substr(\$i, 10) }
        if (index(\$i, field \": \") == 1)      { f=substr(\$i, length(field)+3) }
      }
      if (p==\"kubelet\" && a==arch && index(v, ver)==1) { print f; found=1; exit }
    }
    END { exit !found }
  "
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

# dpkg does not wait for its lock, and on Ubuntu unattended-upgrades holds
# it for minutes at a time, daily and after a boot. An install that finds
# it held is tried again every 10 seconds for up to 10 minutes, and then
# fails with the message from dpkg. Any other failure fails at once.
#
# A conffile the admin edited, such as /etc/default/kubelet with its
# KUBELET_EXTRA_ARGS, is kept when the package ships a new version of it,
# which dpkg writes beside it as .dpkg-dist. Without these options dpkg
# would ask, find no one on stdin, and leave the package unconfigured.
dpkg_install() {
  waited=0
  until dpkg --force-confdef --force-confold -i "$@" 2>"${WORKDIR}/dpkg-install.err"; do
    cat "${WORKDIR}/dpkg-install.err" >&2
    if ! grep -q "locked by another process" "${WORKDIR}/dpkg-install.err" || [ "${waited}" -ge 600 ]; then
      return 1
    fi
    echo "dpkg is in use by another package manager run; trying again in 10s"
    sleep 10
    waited=$((waited + 10))
  done
  cat "${WORKDIR}/dpkg-install.err" >&2
}

# run_kubeadm runs kubeadm, showing its output as it goes. When kubeadm
# fails after it began replacing static Pod manifests, it has put the
# earlier ones back, but what made the new ones fail, usually the
# cluster configuration, is still there: running it again would take this
# node control plane down for the same several minutes. Such a failure
# exits with KUBEADM_ROLLED_BACK_EXIT, on which the Job fails at once. A
# failure before any manifest was replaced changed nothing, and keeps the
# Job retries. kubeadm only says which component did not come up, so the
# last line adds the error that component last logged, which is what an
# admin needs to fix the configuration.
run_kubeadm() {
  rm -f "${WORKDIR}/kubeadm.status"
  { "$@" 2>&1 || echo "$?" > "${WORKDIR}/kubeadm.status"; } | tee "${WORKDIR}/kubeadm.log"
  [ -f "${WORKDIR}/kubeadm.status" ] || return 0
  if ! grep -q "^\[upgrade/staticpods\] .*backing up" "${WORKDIR}/kubeadm.log"; then
    return "$(cat "${WORKDIR}/kubeadm.status")"
  fi
  echo "kubeadm restored the static Pod manifests it had replaced; not retrying, since the same cause would take this node down again" >&2
  cause="$(grep "^error: " "${WORKDIR}/kubeadm.log" | tail -1)"
  comp="$(sed -n "s/.*static Pod hash for component \([a-z-]*\) on Node.*/\1/p" "${WORKDIR}/kubeadm.log" | tail -1)"
  if [ -n "${comp}" ] && command -v crictl >/dev/null 2>&1; then
    id="$(crictl ps -a --state exited --name "${comp}" -q 2>/dev/null | head -1)"
    if [ -n "${id}" ]; then
      words="$(crictl logs --tail 50 "${id}" 2>&1 | grep -E "^(Error: |[EF][0-9]{4} )" | tail -1)"
      [ -z "${words}" ] || cause="${comp} did not start: ${words}"
    fi
  fi
  echo "${cause}" >&2
  exit "${KUBEADM_ROLLED_BACK_EXIT}"
}

case "$(uname -m)" in
  x86_64)  ARCH=amd64 ;;
  aarch64) ARCH=arm64 ;;
  *) echo "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac

BASE_URL="${KUBEADM_RELEASE_BASE_URL:-https://dl.k8s.io/release}"

# Every file this script writes along the way goes in a directory made
# afresh for this run, that only root can enter. Any user of the node can
# create a fixed name in /tmp first and keep the right to write it, and so
# swap the kubeadm fetched there between its checksum check and its
# install. Kept beside the work directories of preflight.sh rather than in
# /tmp, which many hosts hold in memory.
STATE_DIR=/var/lib/kubernetes-upgrade-operator
mkdir -p "${STATE_DIR}"
WORKDIR="$(mktemp -d "${STATE_DIR}/upgrade.XXXXXX")"
# Expanded now on purpose: the directory does not change.
# shellcheck disable=SC2064
trap "rm -rf ${WORKDIR}; rmdir ${STATE_DIR} 2>/dev/null || true" EXIT

# This script must be safe to run more than once on the same host. Its last
# step restarts kubelet, and a restarted kubelet can re-run this
# still-attached container even under restartPolicy: Never; the Job
# backoffLimit can re-run it too. So every step below either skips work
# that is already done or is itself idempotent - above all, a re-run must
# not restart kubelet again, or the two can keep re-triggering each other.
KUBE_VERSION="${TARGET_VERSION#v}"

KUBELET_BIN="$(kubelet_unit_binary)"
CURRENT_KUBELET="$("${KUBELET_BIN}" --version | awk "{print \$2}")"
# The kubelet is replaced the way it was installed. One no package owns -
# installed as a plain binary, as in the kubeadm docs for hosts without a
# package manager, and in Kind node images - is replaced in place by the
# release binary: installing the package over it would leave two kubelets
# and pull in dependencies the host never had.
KUBELET_PKG=none
if command -v dpkg >/dev/null 2>&1 && dpkg -S "${KUBELET_BIN}" >/dev/null 2>&1; then
  KUBELET_PKG=deb
elif command -v rpm >/dev/null 2>&1 && rpm -qf "${KUBELET_BIN}" >/dev/null 2>&1; then
  KUBELET_PKG=rpm
fi
# A kubelet an rpm owns cannot be upgraded yet: the repository the kubeadm
# docs set up excludes it from dnf and serves one minor version. Found only
# at the kubelet step, the node would already run the new control plane
# with its old kubelet, so it is refused before kubeadm changes anything.
# Preflight refuses such a node too; this covers one that joined since.
if [ "${KUBELET_PKG}" = "rpm" ] && [ "${CURRENT_KUBELET#v}" != "${KUBE_VERSION}" ]; then
  echo "the kubelet on $(hostname) is installed from the rpm package $(rpm -qf "${KUBELET_BIN}"), which this operator cannot upgrade yet; nothing on the node was changed" >&2
  exit 1
fi

if [ "${UPGRADE_MODE}" != "none" ]; then
  # Replaced where it is, not always in /usr/bin: a kubeadm installed by
  # hand usually lives in /usr/local/bin, which comes first on PATH, so a
  # new one written elsewhere would never run.
  KUBEADM_BIN="$(command -v kubeadm || echo /usr/bin/kubeadm)"
  if [ -n "${KUBEADM_SHA256}" ] && echo "${KUBEADM_SHA256}  ${KUBEADM_BIN}" | sha256sum -c - >/dev/null 2>&1; then
    echo "kubeadm ${TARGET_VERSION} already installed (matches pinned checksum); skipping fetch"
  else
    echo "fetching kubeadm ${TARGET_VERSION} for linux/${ARCH}"
    fetch -o "${WORKDIR}/kubeadm" "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubeadm"

    EXPECTED_KUBEADM_SHA="${KUBEADM_SHA256}"
    if [ -z "${EXPECTED_KUBEADM_SHA}" ]; then
      if [ "${ALLOW_UNPINNED_CHECKSUMS}" != "true" ]; then
        echo "no pinned checksum for kubeadm ${TARGET_VERSION}; refusing an unverifiable fetch" >&2
        exit 1
      fi
      echo "WARNING: kubeadm ${TARGET_VERSION} is not in the pinned checksum table; falling back to the checksum served alongside the binary" >&2
      EXPECTED_KUBEADM_SHA="$(fetch "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubeadm.sha256")"
    fi
    echo "${EXPECTED_KUBEADM_SHA}  ${WORKDIR}/kubeadm" | sha256sum -c -
    install -m 0755 "${WORKDIR}/kubeadm" "${KUBEADM_BIN}"
  fi

  # kubeadm upgrade apply/node must run BEFORE the kubelet package is
  # touched: it expects the currently-running kubelet during its own
  # health checks and manifest updates. Upgrading kubelet first risks it
  # picking up control-plane manifests kubeadm has not finished writing yet.
  # Only the checks the cluster admin listed are ignored: the operator ran
  # these same checks on every node before starting (see preflight.sh), so
  # any other one failing now means the node changed since, and kubeadm
  # should stop.
  if [ -n "${KUBEADM_IGNORE_PREFLIGHT_ERRORS}" ]; then
    set -- "--ignore-preflight-errors=${KUBEADM_IGNORE_PREFLIGHT_ERRORS}"
  else
    set --
  fi
  # kubeadm applies patches only when it is given them; otherwise it writes
  # the static Pod manifests and kubelet configuration of this node again
  # without them. A node without the directory has none to keep.
  if [ -n "${KUBEADM_PATCHES_DIR}" ] && [ -d "${KUBEADM_PATCHES_DIR}" ]; then
    set -- "$@" "--patches=${KUBEADM_PATCHES_DIR}"
  fi
  if [ "${UPGRADE_MODE}" = "apply" ]; then
    run_kubeadm "${KUBEADM_BIN}" upgrade apply "${TARGET_VERSION}" -y "$@"
  else
    run_kubeadm "${KUBEADM_BIN}" upgrade node "$@"
  fi
fi

if [ "${UPGRADE_KUBELET}" != "true" ]; then
  echo "kubeadm step for ${TARGET_VERSION} complete; kubelet left for its own stage"
  exit 0
fi

if [ "${CURRENT_KUBELET#v}" = "${KUBE_VERSION}" ]; then
  echo "kubelet ${TARGET_VERSION} already installed; skipping package install"
elif [ "${KUBELET_PKG}" = "none" ]; then
  echo "kubelet at ${KUBELET_BIN} belongs to no package; replacing the binary"
  NEW_KUBELET="${KUBELET_BIN}.kuo-new"
  fetch -o "${NEW_KUBELET}" "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubelet"
  EXPECTED_KUBELET_SHA="${KUBELET_SHA256}"
  if [ -z "${EXPECTED_KUBELET_SHA}" ]; then
    if [ "${ALLOW_UNPINNED_CHECKSUMS}" != "true" ]; then
      rm -f "${NEW_KUBELET}"
      echo "no pinned checksum for kubelet ${TARGET_VERSION}; refusing an unverifiable fetch" >&2
      exit 1
    fi
    echo "WARNING: kubelet ${TARGET_VERSION} is not in the pinned checksum table; falling back to the checksum served alongside the binary" >&2
    EXPECTED_KUBELET_SHA="$(fetch "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubelet.sha256")"
  fi
  if ! echo "${EXPECTED_KUBELET_SHA}  ${NEW_KUBELET}" | sha256sum -c -; then
    rm -f "${NEW_KUBELET}"
    exit 1
  fi
  chmod 0755 "${NEW_KUBELET}"
  # Written next to the old binary so this is a rename within one
  # filesystem: the path never holds a partial file, and the running
  # kubelet keeps its own copy until it is restarted below.
  mv -f "${NEW_KUBELET}" "${KUBELET_BIN}"
elif [ "${KUBELET_PKG}" = "deb" ]; then
  # apt-get is not used: it drops privileges to the _apt user to fetch
  # package lists, then needs to chmod and unlink the files it owns in
  # /var/lib/apt/lists/partial, which needs CAP_FOWNER, a capability this
  # process deliberately does not have. Fetching the exact .deb directly
  # and installing it with dpkg touches only the root-owned dpkg database,
  # and keeps the same checksum-verified direct fetch as the kubeadm
  # binary above.
  DEB_BASE_URL="$(kubelet_deb_repo)"
  PKG_INDEX="$(fetch "${DEB_BASE_URL}/Packages")"
  if ! DEB_PATH="$(printf "%s" "${PKG_INDEX}" | kubelet_deb_field Filename)"; then
    echo "could not find a kubelet ${KUBE_VERSION} package for ${ARCH} in ${DEB_BASE_URL}" >&2
    exit 1
  fi
  INDEX_DEB_SHA256="$(printf "%s" "${PKG_INDEX}" | kubelet_deb_field SHA256)"

  EXPECTED_KUBELET_DEB_SHA="${KUBELET_DEB_SHA256}"
  if [ -z "${EXPECTED_KUBELET_DEB_SHA}" ]; then
    if [ "${ALLOW_UNPINNED_CHECKSUMS}" != "true" ]; then
      echo "no pinned checksum for the kubelet ${KUBE_VERSION} package; refusing an unverifiable fetch" >&2
      exit 1
    fi
    echo "WARNING: kubelet ${KUBE_VERSION} package is not pinned; falling back to the checksum from the package index" >&2
    EXPECTED_KUBELET_DEB_SHA="${INDEX_DEB_SHA256}"
  fi
  fetch -o "${WORKDIR}/kubelet.deb" "${DEB_BASE_URL}/${DEB_PATH}"
  echo "${EXPECTED_KUBELET_DEB_SHA}  ${WORKDIR}/kubelet.deb" | sha256sum -c -

  # dpkg -i does not resolve dependencies the way apt-get normally would -
  # a host whose kubelet was never installed with real apt dependency
  # resolution (e.g. this dpkg path is all it has ever gone through) can
  # be missing plain packages kubelet depends on (conntrack, ethtool,
  # socat, ebtables, and similar), and those packages can be missing their
  # own. Read the REAL dependency list out of the .deb itself rather than
  # guessing/hardcoding one, and fetch any that are missing, with theirs,
  # from the distro archive rather than the Kubernetes package repo.
  MISSING_DEPS="$(
    dpkg-deb -f "${WORKDIR}/kubelet.deb" Depends | dep_names |
      while read -r dep; do
        satisfied "$dep" || echo "$dep"
      done
  )"

  # The archive is trusted the way apt trusts it, not by how it is
  # reached: its InRelease is signed with the distro key already on the
  # host, lists the checksum of the package index, and the index lists the
  # checksum of each package. Checking a package only against an index
  # fetched over the same plain HTTP would let anyone on the path serve
  # both. Only the part of InRelease the signature covers is read.
  if [ -n "${MISSING_DEPS}" ]; then
    use_os_archive
    ARCHIVE_DIR="${WORKDIR}/archive"
    mkdir -p "${ARCHIVE_DIR}"
    verified_os_release "${ARCHIVE_DIR}"
    INDEX_PATH="main/binary-${ARCH}/Packages.gz"
    INDEX_SHA256="$(awk -v path="${INDEX_PATH}" "
      /^[^ ]/ { in_sha256 = (\$0 == \"SHA256:\"); next }
      in_sha256 && \$3 == path { print \$1; exit }
    " "${ARCHIVE_DIR}/Release")"
    if [ -z "${INDEX_SHA256}" ]; then
      echo "the signed Release of ${OS_ARCHIVE_BASE_URL} lists no ${INDEX_PATH}" >&2
      exit 1
    fi
    fetch -o "${ARCHIVE_DIR}/Packages.gz" "${OS_ARCHIVE_BASE_URL}/dists/${VERSION_CODENAME}/${INDEX_PATH}"
    echo "${INDEX_SHA256}  ${ARCHIVE_DIR}/Packages.gz" | sha256sum -c -
    zcat "${ARCHIVE_DIR}/Packages.gz" > "${ARCHIVE_DIR}/Packages"

    # index_field <package> <field> prints the field of the package built
    # for this architecture, or for all, from the verified index, and fails
    # if the index has no such package.
    index_field() {
      awk -v pkg="$1" -v field="$2" -v arch="${ARCH}" "
        BEGIN { RS=\"\"; FS=\"\n\" }
        {
          p=\"\"; a=\"\"; v=\"\"
          for (i=1;i<=NF;i++) {
            if (\$i ~ /^Package: /)           { p=substr(\$i, 10) }
            else if (\$i ~ /^Architecture: /) { a=substr(\$i, 15) }
            else if (index(\$i, field \": \") == 1) { v=substr(\$i, length(field)+3) }
          }
          if (p==pkg && (a==arch || a==\"all\")) { print v; found=1; exit }
        }
        END { exit !found }
      " "${ARCHIVE_DIR}/Packages"
    }

    NEEDED=""
    TODO="${MISSING_DEPS}"
    while [ -n "${TODO}" ]; do
      NEXT=""
      for dep in ${TODO}; do
        case " ${NEEDED} " in *" ${dep} "*) continue ;; esac
        if ! index_field "${dep}" Package >/dev/null; then
          echo "could not find dependency package ${dep} for ${ARCH} in ${OS_ARCHIVE_BASE_URL}" >&2
          exit 1
        fi
        NEEDED="${NEEDED} ${dep}"
        for sub in $({ index_field "${dep}" Pre-Depends; index_field "${dep}" Depends; } | dep_names); do
          satisfied "${sub}" || NEXT="${NEXT} ${sub}"
        done
      done
      TODO="${NEXT}"
    done

    DEP_DEBS=""
    for dep in ${NEEDED}; do
      DEP_DEB="${ARCHIVE_DIR}/${dep}.deb"
      fetch -o "${DEP_DEB}" "${OS_ARCHIVE_BASE_URL}/$(index_field "${dep}" Filename)"
      echo "$(index_field "${dep}" SHA256)  ${DEP_DEB}" | sha256sum -c -
      DEP_DEBS="${DEP_DEBS} ${DEP_DEB}"
    done
    echo "installing missing dependencies:${NEEDED}"
    # One dpkg run, so that it configures them in dependency order.
    # shellcheck disable=SC2086
    dpkg_install ${DEP_DEBS}
  fi

  dpkg_install "${WORKDIR}/kubelet.deb"
else
  echo "kubelet at ${KUBELET_BIN} comes from an rpm, which this operator cannot upgrade yet" >&2
  exit 1
fi

# Restart kubelet only if the running process predates the installed
# binary. Uses the inode change time (%Z), not the modification time:
# dpkg stamps installed files with the build time recorded in the .deb, so
# mtime would always look older than the running process.
systemctl daemon-reload
KUBELET_PID="$(systemctl show -p MainPID --value kubelet 2>/dev/null || echo 0)"
KUBELET_BIN_CHANGED="$(stat -c %Z "${KUBELET_BIN}")"
KUBELET_STARTED=0
if [ "${KUBELET_PID:-0}" -gt 0 ]; then
  KUBELET_STARTED=$(( $(date +%s) - $(ps -o etimes= -p "${KUBELET_PID}" | tr -d " ") ))
fi
if [ "${KUBELET_STARTED}" -gt "${KUBELET_BIN_CHANGED}" ]; then
  echo "kubelet is already running the installed binary; not restarting it"
else
  systemctl restart kubelet
fi

INSTALLED="$("${KUBELET_BIN}" --version | awk "{print \$2}")"
if [ "${INSTALLED#v}" != "${KUBE_VERSION}" ]; then
  echo "kubelet version mismatch after upgrade: got ${INSTALLED}, want ${TARGET_VERSION}" >&2
  exit 1
fi

echo "upgrade to ${TARGET_VERSION} complete"
'