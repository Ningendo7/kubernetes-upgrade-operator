#!/bin/sh
# Runs the package installs of upgrade.sh for real, inside a Debian or
# Ubuntu container (see make test-executor-deps). The install of the
# missing distro dependencies of the kubelet runs as root on every node
# being upgraded and trusts nothing it fetches until the archive's
# signature vouches for it, so it is checked against the live archive,
# against a faithful mirror, and against forgeries it must refuse.
#
# Expects upgrade.sh mounted at /upgrade.sh. Needs network access.
set -u
export DEBIAN_FRONTEND=noninteractive

# The functions are taken from upgrade.sh itself, so this tests the script
# that ships, not a copy of it.
BLOCK=/tmp/dependency-block.sh
FETCH="$(grep '^fetch() ' /upgrade.sh)"
FUNCTIONS="$(sed -n '/^[a-z_]*() {$/,/^}$/p' /upgrade.sh)"
for f in install_deb_dependencies install_kube_deb kube_deb_index kube_deb_repo kube_deb_field \
  dpkg_install dpkg_run dep_names satisfied use_os_archive verified_os_release; do
  if ! printf '%s\n' "${FUNCTIONS}" | grep -q "^${f}() {$"; then
    echo "could not find ${f}() in upgrade.sh; update $0" >&2
    exit 1
  fi
done
if [ -z "${FETCH}" ]; then
  echo "could not find fetch() in upgrade.sh; update $0" >&2
  exit 1
fi
# printf, not echo, which in dash turns the \n in their awk programs into
# line breaks.
printf '%s\n' "${FETCH}" "${FUNCTIONS}" > /tmp/functions.sh
# The call is written out as text, for the shell that runs the block.
# shellcheck disable=SC2016
{ cat /tmp/functions.sh; echo 'install_deb_dependencies "${WORKDIR}/kubelet.deb"'; } > "${BLOCK}"

apt-get -qq update >/dev/null && apt-get -qq install -y curl >/dev/null
ARCH="$(dpkg --print-architecture)"
export ARCH
# shellcheck source=/dev/null
. /etc/os-release
pass=0
fail=0
# result <exit code> <wanted exit code> <description>
result() {
  if [ "$1" = "$2" ]; then
    echo "PASS: $3"
    pass=$((pass + 1))
  else
    echo "FAIL: $3 (exit $1, wanted $2)"
    fail=$((fail + 1))
  fi
}

# A stand-in for the kubelet .deb. Its dependencies cover each case
# install_deb_dependencies handles: one missing with missing dependencies of its own
# (conntrack), one Architecture: all (netbase), a virtual package that an
# installed one provides (debconf-2.0), and one always installed (libc6).
mkdir -p /fake/DEBIAN
printf 'Package: fake-kubelet\nVersion: 1.0\nArchitecture: all\nMaintainer: test <test@example.com>\nDescription: stand-in for kubelet\nDepends: conntrack (>= 1:1.4), netbase, debconf-2.0, libc6 (>= 2.34)\n' \
  > /fake/DEBIAN/control
# It keeps what it fetches in the work directory upgrade.sh makes.
WORKDIR="$(mktemp -d)"
export WORKDIR
dpkg-deb --build /fake "${WORKDIR}/kubelet.deb" >/dev/null
DEPS_UNDER_TEST="conntrack libnetfilter-conntrack3 libnfnetlink0 libmnl0 netbase"

# run_block <archive URL> installs the dependencies of the stand-in, with
# the dependencies under test removed, so each run has to fetch them again.
run_block() {
  # shellcheck disable=SC2086
  dpkg --purge --force-depends ${DEPS_UNDER_TEST} >/dev/null 2>&1 || true
  # What an earlier run fetched, as a fresh work directory would not have.
  rm -rf "${WORKDIR}/archive"
  # shellcheck disable=SC1090
  (set -eu; export OS_PACKAGE_ARCHIVE_BASE_URL="$1"; . "${BLOCK}") >/tmp/out 2>&1
  rc=$?
  tail -n 3 /tmp/out | sed 's/^/    /'
  return "${rc}"
}

case "${ID}:${ARCH}" in
  ubuntu:amd64) REAL=http://archive.ubuntu.com/ubuntu ;;
  ubuntu:arm64) REAL=http://ports.ubuntu.com/ubuntu-ports ;;
  debian:*) REAL=http://deb.debian.org/debian ;;
  *) echo "no archive known for ${ID} on ${ARCH}" >&2; exit 1 ;;
esac

echo "== ${PRETTY_NAME} ${ARCH}"
run_block "${REAL}"
result $? 0 "live archive: missing dependencies fetched, verified and installed"
grep "installing missing dependencies" /tmp/out | sed 's/^/    /'
for pkg in ${DEPS_UNDER_TEST}; do
  dpkg-query -W -f='${Status}' "${pkg}" 2>/dev/null | grep -q 'ok installed$'
  result $? 0 "${pkg} installed and configured"
done
if grep -q "debconf-2.0" /tmp/out; then rc=1; else rc=0; fi
result "${rc}" 0 "virtual debconf-2.0, provided by an installed package, not fetched"

# A local mirror holding exactly the files the block reads.
M=/mirror/good
IDX="dists/${VERSION_CODENAME}/main/binary-${ARCH}/Packages.gz"
mkdir -p "${M}/dists/${VERSION_CODENAME}/main/binary-${ARCH}"
curl -fsSL -o "${M}/dists/${VERSION_CODENAME}/InRelease" "${REAL}/dists/${VERSION_CODENAME}/InRelease"
curl -fsSL -o "${M}/${IDX}" "${REAL}/${IDX}"
filename_of() {
  zcat "${M}/${IDX}" | awk -v pkg="$1" 'BEGIN { RS=""; FS="\n" }
    { p=""; f=""
      for (i=1; i<=NF; i++) {
        if ($i ~ /^Package: /) p=substr($i, 10)
        if ($i ~ /^Filename: /) f=substr($i, 11)
      }
      if (p==pkg) { print f; exit } }'
}
for pkg in ${DEPS_UNDER_TEST}; do
  F="$(filename_of "${pkg}")"
  mkdir -p "${M}/$(dirname "${F}")"
  curl -fsSL -o "${M}/${F}" "${REAL}/${F}"
done
DEB="$(filename_of conntrack)"

run_block "file://${M}"
result $? 0 "faithful mirror accepted"

# A forged index: an attacker's package, with its checksum in an index the
# attacker also serves.
cp -r "${M}" /mirror/evil-index
printf 'not a real package\n' > "/mirror/evil-index/${DEB}"
EVIL_SHA="$(sha256sum "/mirror/evil-index/${DEB}" | cut -d' ' -f1)"
zcat "${M}/${IDX}" | awk -v sha="${EVIL_SHA}" 'BEGIN { RS=""; FS="\n"; ORS="\n\n" }
  { if ($0 ~ /(^|\n)Package: conntrack(\n|$)/) {
      out=""
      for (i=1; i<=NF; i++) { l=$i; if (l ~ /^SHA256: /) l="SHA256: " sha; out=out l (i<NF ? "\n" : "") }
      print out
    } else print }' | gzip -9n > "/mirror/evil-index/${IDX}"
run_block "file:///mirror/evil-index"
result $? 1 "forged Packages.gz refused"

# A forged InRelease: the index checksum edited to match the forged index,
# which breaks the signature.
cp -r /mirror/evil-index /mirror/evil-release
GOOD_IDX_SHA="$(sha256sum "${M}/${IDX}" | cut -d' ' -f1)"
EVIL_IDX_SHA="$(sha256sum "/mirror/evil-release/${IDX}" | cut -d' ' -f1)"
sed -i "s/${GOOD_IDX_SHA}/${EVIL_IDX_SHA}/" "/mirror/evil-release/dists/${VERSION_CODENAME}/InRelease"
if ! grep -q "${EVIL_IDX_SHA}" "/mirror/evil-release/dists/${VERSION_CODENAME}/InRelease"; then
  echo "setup: the index checksum was not found in InRelease" >&2
  exit 1
fi
run_block "file:///mirror/evil-release"
result $? 1 "InRelease edited to vouch for the forged index refused"

# Unsigned text after the signature, claiming the forged index's checksum.
cp -r /mirror/evil-index /mirror/evil-trailer
printf 'SHA256:\n %s 1 main/binary-%s/Packages.gz\n' "${EVIL_IDX_SHA}" "${ARCH}" \
  >> "/mirror/evil-trailer/dists/${VERSION_CODENAME}/InRelease"
run_block "file:///mirror/evil-trailer"
result $? 1 "checksum outside the signed part ignored"

# The kubelet package's conffile, /etc/default/kubelet, is where admins put
# KUBELET_EXTRA_ARGS. A new version that ships a different one must keep
# the admin's edit and install without asking, as the Job has no one to
# answer, while a conffile nobody edited takes the new version.
conffile_deb() {
  rm -rf /conf
  mkdir -p /conf/DEBIAN /conf/etc/default
  printf 'Package: fake-conffile\nVersion: %s\nArchitecture: all\nMaintainer: test <test@example.com>\nDescription: stand-in for kubelet\n' \
    "$1" > /conf/DEBIAN/control
  echo /etc/default/fake-conffile > /conf/DEBIAN/conffiles
  printf '%s\n' "$2" > /conf/etc/default/fake-conffile
  dpkg-deb --build /conf "${WORKDIR}/conffile-$1.deb" >/dev/null
}
conffile_deb 1.0 'EXTRA_ARGS='
conffile_deb 2.0 'EXTRA_ARGS= # 2.0'
# shellcheck disable=SC1091
install_conffile() { (set -eu; . /tmp/functions.sh; dpkg_install "${WORKDIR}/conffile-$1.deb") </dev/null >/tmp/out 2>&1; }

for edited in true false; do
  dpkg --purge fake-conffile >/dev/null 2>&1 || true
  rm -f /etc/default/fake-conffile /etc/default/fake-conffile.dpkg-dist
  install_conffile 1.0 || { cat /tmp/out; exit 1; }
  if [ "${edited}" = true ]; then
    echo 'EXTRA_ARGS=--node-ip=10.0.0.5' > /etc/default/fake-conffile
    want='EXTRA_ARGS=--node-ip=10.0.0.5'
    what="an edited conffile is kept"
  else
    want='EXTRA_ARGS= # 2.0'
    what="an unedited conffile takes the new version"
  fi
  install_conffile 2.0
  rc=$?
  tail -n 3 /tmp/out | sed 's/^/    /'
  result "${rc}" 0 "${what}: installed without a prompt"
  dpkg-query -W -f='${Version} ${Status}' fake-conffile | grep -qx '2.0 install ok installed'
  result $? 0 "${what}: the new version is configured"
  [ "$(cat /etc/default/fake-conffile)" = "${want}" ]
  result $? 0 "${what}: /etc/default holds ${want}"
  if [ "${edited}" = true ]; then
    [ "$(cat /etc/default/fake-conffile.dpkg-dist 2>/dev/null)" = 'EXTRA_ARGS= # 2.0' ]
    result $? 0 "${what}: the new version is beside it as .dpkg-dist"
  fi
done
dpkg --purge fake-conffile >/dev/null 2>&1 || true

# A package the admin holds, as the kubeadm docs have them hold kubeadm,
# the kubelet and kubectl, is upgraded from a Kubernetes package
# repository and held again: dpkg -i drops the hold, and without it a
# later apt-get upgrade moves the package on unasked.
held_deb() {
  rm -rf /held
  mkdir -p /held/DEBIAN
  printf 'Package: fake-held\nVersion: %s\nArchitecture: all\nMaintainer: test <test@example.com>\nDescription: stand-in for kubeadm\n' \
    "$1" > /held/DEBIAN/control
  dpkg-deb --build /held "$2" >/dev/null
}
REPO=/kube-repo/v1.36
mkdir -p "${REPO}/pool"
held_deb 1.35.4-1.1 /tmp/fake-held-old.deb
held_deb 1.36.1-1.1 "${REPO}/pool/fake-held.deb"
NEW_SHA="$(sha256sum "${REPO}/pool/fake-held.deb" | cut -d' ' -f1)"
printf 'Package: fake-held\nVersion: 1.36.1-1.1\nArchitecture: %s\nFilename: pool/fake-held.deb\nSHA256: %s\n' \
  "${ARCH}" "${NEW_SHA}" > "${REPO}/Packages"
for held in true false; do
  dpkg --purge fake-held >/dev/null 2>&1 || true
  dpkg -i /tmp/fake-held-old.deb >/dev/null
  what="a package no one holds"
  if [ "${held}" = true ]; then
    apt-mark hold fake-held >/dev/null
    what="a held package"
  fi
  rm -f "${WORKDIR}/kube-packages"
  # shellcheck disable=SC1091
  (set -eu; . /tmp/functions.sh; export KUBE_VERSION=1.36.1 KUBE_DEB_REPO_BASE_URL='file:///kube-repo/{minor}' \
    ALLOW_UNPINNED_CHECKSUMS=false; install_kube_deb fake-held "${NEW_SHA}") </dev/null >/tmp/out 2>&1
  rc=$?
  tail -n 2 /tmp/out | sed 's/^/    /'
  result "${rc}" 0 "${what}: upgraded from the Kubernetes repository"
  dpkg-query -W -f='${Version}' fake-held | grep -qx '1.36.1-1.1'
  result $? 0 "${what}: at the new version"
  if [ "${held}" = true ]; then
    apt-mark showhold | grep -qx fake-held
    result $? 0 "${what}: held again"
  else
    if apt-mark showhold | grep -qx fake-held; then rc=1; else rc=0; fi
    result "${rc}" 0 "${what}: still not held"
  fi
done
dpkg --purge fake-held >/dev/null 2>&1 || true

echo "== ${pass} passed, ${fail} failed"
[ "${fail}" -eq 0 ]
