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

# Everything from here on runs against the HOST's own namespaces - its own
# filesystem, network, and binaries (curl, apt-get/dnf, kubeadm, systemctl),
# not this container's. That's deliberate: it's the closest equivalent to
# an admin SSH'd into the machine running these commands by hand. The body
# is single-quoted so the host's shell expands it, from the variables
# exported above.
# shellcheck disable=SC2016
exec nsenter --target 1 --mount --uts --ipc --net --pid -- /bin/sh -c '
set -eu

case "$(uname -m)" in
  x86_64)  ARCH=amd64 ;;
  aarch64) ARCH=arm64 ;;
  *) echo "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac

BASE_URL="${KUBEADM_RELEASE_BASE_URL:-https://dl.k8s.io/release}"

# This script must be safe to run more than once on the same host. Its last
# step restarts kubelet, and a restarted kubelet can re-run this
# still-attached container even under restartPolicy: Never; the Job
# backoffLimit can re-run it too. So every step below either skips work
# that is already done or is itself idempotent - above all, a re-run must
# not restart kubelet again, or the two can keep re-triggering each other.
KUBE_VERSION="${TARGET_VERSION#v}"

if [ "${UPGRADE_MODE}" != "none" ]; then
  # Replaced where it is, not always in /usr/bin: a kubeadm installed by
  # hand usually lives in /usr/local/bin, which comes first on PATH, so a
  # new one written elsewhere would never run.
  KUBEADM_BIN="$(command -v kubeadm || echo /usr/bin/kubeadm)"
  if [ -n "${KUBEADM_SHA256}" ] && echo "${KUBEADM_SHA256}  ${KUBEADM_BIN}" | sha256sum -c - >/dev/null 2>&1; then
    echo "kubeadm ${TARGET_VERSION} already installed (matches pinned checksum); skipping fetch"
  else
    echo "fetching kubeadm ${TARGET_VERSION} for linux/${ARCH}"
    curl -fsSL -o /tmp/kubeadm.new "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubeadm"

    EXPECTED_KUBEADM_SHA="${KUBEADM_SHA256}"
    if [ -z "${EXPECTED_KUBEADM_SHA}" ]; then
      if [ "${ALLOW_UNPINNED_CHECKSUMS}" != "true" ]; then
        echo "no pinned checksum for kubeadm ${TARGET_VERSION}; refusing an unverifiable fetch" >&2
        exit 1
      fi
      echo "WARNING: kubeadm ${TARGET_VERSION} is not in the pinned checksum table; falling back to the checksum served alongside the binary" >&2
      EXPECTED_KUBEADM_SHA="$(curl -fsSL "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubeadm.sha256")"
    fi
    echo "${EXPECTED_KUBEADM_SHA}  /tmp/kubeadm.new" | sha256sum -c -
    install -m 0755 /tmp/kubeadm.new "${KUBEADM_BIN}"
    rm -f /tmp/kubeadm.new
  fi

  # kubeadm upgrade apply/node must run BEFORE the kubelet package is
  # touched: it expects the currently-running kubelet during its own
  # health checks and manifest updates. Upgrading kubelet first risks it
  # picking up control-plane manifests kubeadm has not finished writing yet.
  if [ "${UPGRADE_MODE}" = "apply" ]; then
    # Preflight errors are not ignored: the operator ran these same checks
    # on every node before starting (see preflight.sh), so one failing now
    # means the node changed since, and kubeadm should stop.
    "${KUBEADM_BIN}" upgrade apply "${TARGET_VERSION}" -y
  else
    "${KUBEADM_BIN}" upgrade node
  fi
fi

if [ "${UPGRADE_KUBELET}" != "true" ]; then
  echo "kubeadm step for ${TARGET_VERSION} complete; kubelet left for its own stage"
  exit 0
fi

CURRENT_KUBELET="$(kubelet --version 2>/dev/null | awk "{print \$2}" || true)"
# The kubelet is replaced the way it was installed. One no package owns -
# installed as a plain binary, as in the kubeadm docs for hosts without a
# package manager, and in Kind node images - is replaced in place by the
# release binary: installing the package over it would leave two kubelets
# and pull in dependencies the host never had.
KUBELET_BIN="$(readlink -f "$(command -v kubelet)")"
KUBELET_PKG=none
if command -v dpkg >/dev/null 2>&1 && dpkg -S "${KUBELET_BIN}" >/dev/null 2>&1; then
  KUBELET_PKG=deb
elif command -v rpm >/dev/null 2>&1 && rpm -qf "${KUBELET_BIN}" >/dev/null 2>&1; then
  KUBELET_PKG=rpm
fi
if [ "${CURRENT_KUBELET#v}" = "${KUBE_VERSION}" ]; then
  echo "kubelet ${TARGET_VERSION} already installed; skipping package install"
elif [ "${KUBELET_PKG}" = "none" ]; then
  echo "kubelet at ${KUBELET_BIN} belongs to no package; replacing the binary"
  NEW_KUBELET="${KUBELET_BIN}.kuo-new"
  curl -fsSL -o "${NEW_KUBELET}" "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubelet"
  EXPECTED_KUBELET_SHA="${KUBELET_SHA256}"
  if [ -z "${EXPECTED_KUBELET_SHA}" ]; then
    if [ "${ALLOW_UNPINNED_CHECKSUMS}" != "true" ]; then
      rm -f "${NEW_KUBELET}"
      echo "no pinned checksum for kubelet ${TARGET_VERSION}; refusing an unverifiable fetch" >&2
      exit 1
    fi
    echo "WARNING: kubelet ${TARGET_VERSION} is not in the pinned checksum table; falling back to the checksum served alongside the binary" >&2
    EXPECTED_KUBELET_SHA="$(curl -fsSL "${BASE_URL}/${TARGET_VERSION}/bin/linux/${ARCH}/kubelet.sha256")"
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
  MINOR_CHANNEL="$(printf "%s" "${KUBE_VERSION}" | cut -d. -f1,2)"
  DEB_BASE_URL="${KUBE_DEB_REPO_BASE_URL:-https://pkgs.k8s.io/core:/stable:/v${MINOR_CHANNEL}/deb}"
  PKG_INDEX="$(curl -fsSL "${DEB_BASE_URL}/Packages")"
  RESULT="$(printf "%s" "${PKG_INDEX}" | awk -v arch="${ARCH}" -v ver="${KUBE_VERSION}-" "
    BEGIN { RS=\"\"; FS=\"\n\" }
    {
      p=\"\"; a=\"\"; v=\"\"; f=\"\"; s=\"\"
      for (i=1;i<=NF;i++) {
        line=\$i
        if (line ~ /^Package: /)           { p=line; sub(/^Package: /,\"\",p) }
        else if (line ~ /^Architecture: /)  { a=line; sub(/^Architecture: /,\"\",a) }
        else if (line ~ /^Version: /)       { v=line; sub(/^Version: /,\"\",v) }
        else if (line ~ /^Filename: /)      { f=line; sub(/^Filename: /,\"\",f) }
        else if (line ~ /^SHA256: /)        { s=line; sub(/^SHA256: /,\"\",s) }
      }
      if (p==\"kubelet\" && a==arch && index(v, ver)==1) { print f, s; exit }
    }
  ")"
  if [ -z "${RESULT}" ]; then
    echo "could not find a kubelet ${KUBE_VERSION} package for ${ARCH} in ${DEB_BASE_URL}" >&2
    exit 1
  fi
  DEB_PATH="${RESULT%% *}"
  INDEX_DEB_SHA256="${RESULT##* }"

  EXPECTED_KUBELET_DEB_SHA="${KUBELET_DEB_SHA256}"
  if [ -z "${EXPECTED_KUBELET_DEB_SHA}" ]; then
    if [ "${ALLOW_UNPINNED_CHECKSUMS}" != "true" ]; then
      echo "no pinned checksum for the kubelet ${KUBE_VERSION} package; refusing an unverifiable fetch" >&2
      exit 1
    fi
    echo "WARNING: kubelet ${KUBE_VERSION} package is not pinned; falling back to the checksum from the package index" >&2
    EXPECTED_KUBELET_DEB_SHA="${INDEX_DEB_SHA256}"
  fi
  curl -fsSL -o /tmp/kubelet.new.deb "${DEB_BASE_URL}/${DEB_PATH}"
  echo "${EXPECTED_KUBELET_DEB_SHA}  /tmp/kubelet.new.deb" | sha256sum -c -

  # dpkg -i does not resolve dependencies the way apt-get normally would -
  # a host whose kubelet was never installed with real apt dependency
  # resolution (e.g. this dpkg path is all it has ever gone through) can
  # be missing plain packages kubelet depends on (conntrack, ethtool,
  # socat, ebtables, and similar). Read the REAL dependency list out of
  # the .deb itself rather than guessing/hardcoding one, and fetch any
  # that are missing the same checksum-verified way, from the distro
  # archive rather than the Kubernetes package repo.
  MISSING_DEPS="$(
    dpkg-deb -f /tmp/kubelet.new.deb Depends |
      tr "," "\n" |
      sed -e "s/^ *//" -e "s/ *(.*//" -e "s/ .*//" |
      while read -r dep; do
        dpkg -s "$dep" >/dev/null 2>&1 || echo "$dep"
      done
  )"

  if [ -n "${MISSING_DEPS}" ]; then
    . /etc/os-release
    case "${ARCH}" in
      amd64) OS_ARCHIVE_DEFAULT="http://archive.ubuntu.com/ubuntu" ;;
      arm64) OS_ARCHIVE_DEFAULT="http://ports.ubuntu.com/ubuntu-ports" ;;
    esac
    if [ "${ID:-}" = "debian" ]; then
      OS_ARCHIVE_DEFAULT="http://deb.debian.org/debian"
    fi
    OS_ARCHIVE_BASE_URL="${OS_PACKAGE_ARCHIVE_BASE_URL:-${OS_ARCHIVE_DEFAULT}}"
    OS_INDEX="$(curl -fsSL "${OS_ARCHIVE_BASE_URL}/dists/${VERSION_CODENAME}/main/binary-${ARCH}/Packages.gz" | zcat)"

    for dep in ${MISSING_DEPS}; do
      DEP_RESULT="$(printf "%s" "${OS_INDEX}" | awk -v pkg="${dep}" -v arch="${ARCH}" "
        BEGIN { RS=\"\"; FS=\"\n\" }
        {
          p=\"\"; a=\"\"; f=\"\"; s=\"\"
          for (i=1;i<=NF;i++) {
            line=\$i
            if (line ~ /^Package: /)           { p=line; sub(/^Package: /,\"\",p) }
            else if (line ~ /^Architecture: /)  { a=line; sub(/^Architecture: /,\"\",a) }
            else if (line ~ /^Filename: /)      { f=line; sub(/^Filename: /,\"\",f) }
            else if (line ~ /^SHA256: /)        { s=line; sub(/^SHA256: /,\"\",s) }
          }
          if (p==pkg && a==arch) { print f, s; exit }
        }
      ")"
      if [ -z "${DEP_RESULT}" ]; then
        echo "could not find dependency package ${dep} for ${ARCH} in ${OS_ARCHIVE_BASE_URL}" >&2
        exit 1
      fi
      DEP_PATH="${DEP_RESULT%% *}"
      DEP_SHA256="${DEP_RESULT##* }"
      curl -fsSL -o "/tmp/${dep}.deb" "${OS_ARCHIVE_BASE_URL}/${DEP_PATH}"
      echo "${DEP_SHA256}  /tmp/${dep}.deb" | sha256sum -c -
      dpkg -i "/tmp/${dep}.deb"
      rm -f "/tmp/${dep}.deb"
    done
  fi

  dpkg -i /tmp/kubelet.new.deb
  rm -f /tmp/kubelet.new.deb
elif command -v dnf >/dev/null 2>&1; then
  dnf install -y "kubelet-${KUBE_VERSION}"
else
  echo "kubelet at ${KUBELET_BIN} comes from an rpm, but dnf is not installed to upgrade it" >&2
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

INSTALLED="$(kubelet --version | awk "{print \$2}")"
if [ "${INSTALLED#v}" != "${KUBE_VERSION}" ]; then
  echo "kubelet version mismatch after upgrade: got ${INSTALLED}, want ${TARGET_VERSION}" >&2
  exit 1
fi

echo "upgrade to ${TARGET_VERSION} complete"
'