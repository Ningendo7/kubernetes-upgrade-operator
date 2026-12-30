#!/bin/sh
# Runs preflight.sh and upgrade.sh against a kubelet installed from the
# Kubernetes rpm repository, inside a Rocky Linux container (see make
# test-executor-rpm). The operator cannot upgrade such a kubelet, so both
# must refuse the node before kubeadm or anything else on it changes, and
# still pass a node whose rpm kubelet is already at the target.
#
# Expects upgrade.sh and preflight.sh mounted at /upgrade.sh and
# /preflight.sh, and KUBELET_VERSION (installed) and TARGET_VERSION (one
# minor above) set. Needs network access.
set -u
: "${KUBELET_VERSION:?KUBELET_VERSION must be set, e.g. 1.35.1}"
: "${TARGET_VERSION:?TARGET_VERSION must be set, e.g. v1.38.0}"
KUBELET_VERSION="${KUBELET_VERSION#v}"
MINOR="v$(echo "${KUBELET_VERSION}" | cut -d. -f1,2)"

# The repository as the kubeadm installation docs set it up, signature
# checks and the exclude included.
cat > /etc/yum.repos.d/kubernetes.repo <<EOF
[kubernetes]
name=Kubernetes
baseurl=https://pkgs.k8s.io/core:/stable:/${MINOR}/rpm/
enabled=1
gpgcheck=1
gpgkey=https://pkgs.k8s.io/core:/stable:/${MINOR}/rpm/repodata/repomd.xml.key
exclude=kubelet kubeadm kubectl cri-tools kubernetes-cni
EOF
if ! dnf -q -y install --disableexcludes=kubernetes "kubelet-${KUBELET_VERSION}" >/dev/null; then
  echo "could not install kubelet ${KUBELET_VERSION} from ${MINOR}'s rpm repository" >&2
  exit 1
fi
INSTALLED_RPM="$(rpm -q kubelet)"

# Both scripts enter the host's namespaces; in this container the host is
# the container itself, so nsenter only runs the command it is given.
# systemctl reports the unit's binary as UNIT_BIN, and every other call,
# like any call of kubeadm or curl, is recorded in CALLS: none of those
# may run before the refusal.
CALLS=/tmp/calls
mkdir -p /opt/plain
cp /usr/bin/kubelet /opt/plain/kubelet
cat > /usr/local/bin/nsenter <<'EOF'
#!/bin/sh
while [ "$#" -gt 0 ] && [ "$1" != "--" ]; do shift; done
shift
exec "$@"
EOF
cat > /usr/local/bin/systemctl <<'EOF'
#!/bin/sh
case "$*" in
  "show -p ExecStart --value kubelet") echo "{ path=${UNIT_BIN} ; argv[]=${UNIT_BIN} ; ignore_errors=no }" ;;
  "show -p MainPID --value kubelet") echo 0 ;;
  *) echo "systemctl $*" >> /tmp/calls ;;
esac
EOF
for tool in kubeadm curl; do
  printf '#!/bin/sh\necho "%s $*" >> /tmp/calls\nexit 1\n' "${tool}" > "/usr/local/bin/${tool}"
done
chmod 0755 /usr/local/bin/nsenter /usr/local/bin/systemctl /usr/local/bin/kubeadm /usr/local/bin/curl

pass=0
fail=0
check() {
  if [ "$1" = true ]; then
    echo "PASS: $2"
    pass=$((pass + 1))
  else
    echo "FAIL: $2"
    fail=$((fail + 1))
  fi
}

# run <unit binary> <script> [VAR=value...] runs the script with the
# variables given, and sets status, err and calls.
run() {
  bin="$1"
  script="$2"
  shift 2
  : > "${CALLS}"
  env UNIT_BIN="${bin}" KUBEADM_ROLLED_BACK_EXIT=3 "$@" sh "${script}" > /tmp/out 2> /tmp/err
  status=$?
  err="$(cat /tmp/err)"
  calls="$(cat "${CALLS}")"
}

refused() {
  [ "${status}" -ne 0 ] && printf "%s" "${err}" | grep -qF "is installed from the rpm package ${INSTALLED_RPM}, which this operator cannot upgrade yet$1"
}

run /usr/bin/kubelet /preflight.sh TARGET_VERSION="${TARGET_VERSION}" PREFLIGHT_MODE=node
check "$(refused "; leave its node group out of the upgrade" && [ -z "${calls}" ] && echo true)" \
  "preflight refuses an rpm kubelet below the target, before fetching anything"

for args in "UPGRADE_MODE=node" "UPGRADE_MODE=apply UPGRADE_KUBELET=false" "UPGRADE_MODE=none"; do
  # shellcheck disable=SC2086
  run /usr/bin/kubelet /upgrade.sh TARGET_VERSION="${TARGET_VERSION}" ${args}
  check "$(refused "; nothing on the node was changed" && [ -z "${calls}" ] && echo true)" \
    "upgrade (${args}) refuses an rpm kubelet below the target, before kubeadm"
done

run /usr/bin/kubelet /upgrade.sh TARGET_VERSION="v${KUBELET_VERSION}" UPGRADE_MODE=none
check "$([ "${status}" -eq 0 ] && ! printf "%s" "${calls}" | grep -qE "^(kubeadm|curl) " && echo true)" \
  "upgrade passes an rpm kubelet already at the target (exit ${status}: ${err})"

# The same kubelet, owned by no package, goes on to fetch kubeadm: what
# stops the runs above is the rpm, not anything else in this container.
run /opt/plain/kubelet /upgrade.sh TARGET_VERSION="${TARGET_VERSION}" UPGRADE_MODE=node
check "$(! printf "%s" "${err}" | grep -q "rpm package" && printf "%s" "${calls}" | grep -q "^curl " && echo true)" \
  "upgrade goes on to fetch kubeadm for a kubelet no package owns"

check "$([ "$(rpm -q kubelet)" = "${INSTALLED_RPM}" ] && echo true)" "the rpm kubelet is still ${INSTALLED_RPM}"

echo "${pass} passed, ${fail} failed"
[ "${fail}" -eq 0 ]
