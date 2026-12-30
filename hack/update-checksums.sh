#!/usr/bin/env bash
#
# Regenerates pkg/checksums/checksums.yaml - the pinned, known-good SHA-256
# table the executor Jobs verify fetched binaries against, instead of
# trusting a checksum served alongside the binary from the same source.
#
# Every value comes from something Kubernetes signed, never from what a
# server says on its own:
#   - the kubeadm, kubelet and kubectl binaries: each is downloaded and its
#     sigstore signature verified with cosign against the Kubernetes
#     release signer (K8S_SIGNER_IDENTITY, K8S_SIGNER_ISSUER); the table
#     records the SHA-256 of the verified bytes.
#   - their .debs: the package repository's InRelease must carry a valid
#     signature by PKGS_KEY_FINGERPRINT, checked against the copy of that
#     key in hack/pkgs.k8s.io-release-key.asc; the Packages file must match
#     the hash InRelease gives it, and each .deb's SHA-256 is read from that
#     Packages file.
# The script fails on anything that does not verify.
#
# Versions already in the table keep their values, since they were
# verified when they were added; VERIFY_ALL=1 verifies every version
# again, about 300 MB of downloads per version. The weekly workflow does
# that and fails if the table differs.
#
# Add versions to KUBE_VERSIONS, rerun, review the diff, commit.
#
# Requires: curl, cosign, gpg, awk, and sha256sum or shasum.
set -euo pipefail

# --- what to pin ------------------------------------------------------------
KUBE_VERSIONS=(
  v1.30.0
  v1.30.14
  v1.31.0
  v1.31.9
  v1.31.14
  v1.32.13
  v1.33.13
  v1.34.13
  v1.35.11
  v1.35.12
  v1.36.7
  v1.36.8
  v1.37.4
  v1.38.0
)
ARCHES=(amd64 arm64)

KUBE_RELEASE_BASE="${KUBE_RELEASE_BASE:-https://dl.k8s.io/release}"
KUBE_DEB_REPO_BASE="${KUBE_DEB_REPO_BASE:-https://pkgs.k8s.io/core:/stable:/v%s/deb}"

# --- who must have signed it -------------------------------------------------
# The identity Kubernetes signs its release binaries with, as its
# "Verify Signed Kubernetes Artifacts" page documents.
K8S_SIGNER_IDENTITY=krel-staging@k8s-releng-prod.iam.gserviceaccount.com
K8S_SIGNER_ISSUER=https://accounts.google.com
# The key that signs every pkgs.k8s.io repository (isv:kubernetes OBS
# Project). hack/pkgs.k8s.io-release-key.asc must hold exactly this key.
PKGS_KEY_FINGERPRINT=DE15B14486CD377B9E876E1A234654DA9A296436

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$ROOT/pkg/checksums/checksums.yaml"
PKGS_KEY="$ROOT/hack/pkgs.k8s.io-release-key.asc"
VERIFY_ALL="${VERIFY_ALL:-0}"
# -------------------------------------------------------------------------

for tool in curl cosign gpg awk; do
  command -v "$tool" >/dev/null || { echo "update-checksums: $tool is required" >&2; exit 1; }
done

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d' ' -f1
  else
    shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

fail() { echo "update-checksums: $*" >&2; exit 1; }

# A keyring holding only the committed key, which must be the pinned one.
export GNUPGHOME="$work/gnupg"
mkdir -m 700 "$GNUPGHOME"
gpg --batch --quiet --import "$PKGS_KEY" 2>/dev/null || fail "cannot import $PKGS_KEY"
keys="$(gpg --batch --with-colons --list-keys | awk -F: '$1 == "fpr" { print $10; exit }')"
[ "$keys" = "$PKGS_KEY_FINGERPRINT" ] || fail "$PKGS_KEY is key $keys, not $PKGS_KEY_FINGERPRINT"
[ "$(gpg --batch --with-colons --list-keys | grep -c '^pub:')" = 1 ] || fail "$PKGS_KEY holds more than one key"

# pinned_value <version> <arch> <name> prints the value the existing table
# has, or nothing.
cp "$OUT" "$work/previous.yaml" 2>/dev/null || : >"$work/previous.yaml"
pinned_value() {
  awk -v v="  $1:" -v a="    $2:" -v n="      $3:" '
    $0 == v { inv = 1; ina = 0; next }
    /^  [^ ]/ { inv = 0 }
    inv && $0 == a { ina = 1; next }
    inv && /^    [^ ]/ { ina = 0 }
    inv && ina && index($0, n " ") == 1 { print substr($0, length(n) + 2); exit }
  ' "$work/previous.yaml"
}

# verified_binary_sha <version> <arch> <name> downloads the binary, verifies
# its signature, and prints the SHA-256 of the verified bytes.
verified_binary_sha() {
  local url="${KUBE_RELEASE_BASE}/$1/bin/linux/$2" dir="$work/bin"
  rm -rf "$dir" && mkdir "$dir"
  for f in "$3" "$3.sig" "$3.cert" "$3.sha256"; do
    curl -fsSL --retry 3 -o "$dir/$f" "$url/$f" || fail "cannot download $1/$2/$f"
  done
  cosign verify-blob "$dir/$3" --signature "$dir/$3.sig" --certificate "$dir/$3.cert" \
    --certificate-identity "$K8S_SIGNER_IDENTITY" --certificate-oidc-issuer "$K8S_SIGNER_ISSUER" \
    >"$dir/cosign.log" 2>&1 || { cat "$dir/cosign.log" >&2; fail "$1/$2/$3 is not signed by $K8S_SIGNER_IDENTITY"; }
  local sha published
  sha="$(sha256_of "$dir/$3")"
  published="$(tr -d '[:space:]' <"$dir/$3.sha256")"
  [ "$sha" = "$published" ] || fail "$1/$2/$3 is signed, but its .sha256 says $published, not $sha"
  rm -rf "$dir"
  printf '%s\n' "$sha"
}

# verified_packages <minor> prints the path of the minor's Packages file,
# once the repository's signature and the file's hash are verified.
verified_packages() {
  local minor="$1" dir="$work/deb-$1" base
  if [ ! -f "$dir/Packages" ]; then
    mkdir -p "$dir"
    # KUBE_DEB_REPO_BASE is a printf template with one %s for the minor.
    # shellcheck disable=SC2059
    base="$(printf "$KUBE_DEB_REPO_BASE" "$minor")"
    curl -fsSL --retry 3 -o "$dir/InRelease" "$base/InRelease" || fail "cannot download the v$minor InRelease"
    # Only a good signature by the pinned key counts, and only the text it
    # covers is read.
    gpg --batch --status-fd 3 --output "$dir/Release" --decrypt "$dir/InRelease" 3>"$dir/status" 2>/dev/null ||
      fail "the v$minor InRelease does not verify"
    awk -v fpr="$PKGS_KEY_FINGERPRINT" '$2 == "VALIDSIG" && $NF == fpr { ok = 1 } END { exit !ok }' "$dir/status" ||
      fail "the v$minor InRelease is not signed by $PKGS_KEY_FINGERPRINT"
    curl -fsSL --retry 3 -o "$dir/Packages" "$base/Packages" || fail "cannot download the v$minor Packages"
    local want
    want="$(awk '/^SHA256:/ { s = 1; next } /^[^ ]/ { s = 0 } s && $3 == "Packages" { print $1 }' "$dir/Release")"
    [ -n "$want" ] || fail "the v$minor InRelease lists no SHA-256 for Packages"
    [ "$(sha256_of "$dir/Packages")" = "$want" ] || fail "the v$minor Packages does not match its signed hash"
  fi
  printf '%s\n' "$dir/Packages"
}

# deb_sha <version> <arch> <package> prints the SHA-256 the verified
# Packages file gives the package, the first build of the version as the
# executor scripts pick it.
deb_sha() {
  local ver="${1#v}" arch="$2" packages
  packages="$(verified_packages "$(printf %s "$ver" | cut -d. -f1,2)")"
  awk -v arch="$arch" -v ver="${ver}-" -v pkg="$3" '
    BEGIN { RS=""; FS="\n" }
    {
      p=""; a=""; v=""; s=""
      for (i=1;i<=NF;i++) {
        line=$i
        if (line ~ /^Package: /)          { p=line; sub(/^Package: /,"",p) }
        else if (line ~ /^Architecture: /) { a=line; sub(/^Architecture: /,"",a) }
        else if (line ~ /^Version: /)      { v=line; sub(/^Version: /,"",v) }
        else if (line ~ /^SHA256: /)       { s=line; sub(/^SHA256: /,"",s) }
      }
      if (p==pkg && a==arch && index(v, ver)==1) { print s; exit }
    }
  ' "$packages"
}

# value <version> <arch> <name> prints the checksum to pin: the existing one,
# unless VERIFY_ALL is set or there is none, then a verified one.
value() {
  local old
  old="$(pinned_value "$1" "$2" "$3")"
  if [ "$VERIFY_ALL" != 1 ] && [ -n "$old" ]; then
    printf '%s\n' "$old"
    return
  fi
  echo "update-checksums: verifying $1/$2/$3" >&2
  case "$3" in
  *_deb) deb_sha "$1" "$2" "${3%_deb}" ;;
  *) verified_binary_sha "$1" "$2" "$3" ;;
  esac
}

next="$work/checksums.yaml"
emit() { printf '%s\n' "$1" >>"$next"; }

emit "# Pinned, known-good SHA-256 checksums for the artifacts the executor"
emit "# Jobs fetch. Regenerate with hack/update-checksums.sh; review and commit."
emit "# DO NOT edit values by hand."
emit "versions:"
for v in "${KUBE_VERSIONS[@]}"; do
  emit "  ${v}:"
  for arch in "${ARCHES[@]}"; do
    emit "    ${arch}:"
    for name in kubeadm kubeadm_deb kubelet kubelet_deb kubectl kubectl_deb; do
      sum="$(value "$v" "$arch" "$name")"
      [ -n "$sum" ] || fail "the v${v#v} repository has no ${name%_deb} ${v#v} for ${arch}"
      emit "      ${name}: ${sum}"
    done
  done
done

mv "$next" "$OUT"
echo "wrote ${OUT}"
