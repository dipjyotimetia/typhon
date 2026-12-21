#!/bin/sh
# Install the typhon CLI from a GitHub release, after checking it.
#
#   curl -fsSL https://raw.githubusercontent.com/dipjyotimetia/typhon/main/scripts/install.sh | sh
#   curl -fsSL .../install.sh | sh -s -- --version v0.2.0 --dir ~/.local/bin
#
# The archive's SHA-256 must match checksums.txt from the same release, or
# nothing is installed. When cosign is on the PATH, the keyless signature on
# checksums.txt is checked too, against this repository's release workflow
# for that tag; pass --require-signature to refuse to install without it.
#
# TYPHON_DOWNLOAD_BASE replaces https://github.com/dipjyotimetia/typhon/releases/download/<tag>
# for a mirror; it needs --version, and the signature is then not checked.
#
# Linux and macOS, amd64 and arm64. On Windows, download the zip from the
# release page or use Scoop.
set -eu

# Everything runs from main, called on the last line, so a download cut off
# half-way through `curl | sh` runs nothing.
main() {

  repo="dipjyotimetia/typhon"
  version="latest"
  dir="${TYPHON_INSTALL_DIR:-/usr/local/bin}"
  require_sig=0

  usage() {
    cat <<USAGE
  Usage: install.sh [--version vX.Y.Z|latest] [--dir DIR] [--require-signature]

    --version            release tag to install (default: latest)
    --dir                directory to put typhon in (default: /usr/local/bin,
                         or \$TYPHON_INSTALL_DIR)
    --require-signature  fail unless cosign is installed and the signature on
                         checksums.txt verifies
USAGE
  }

  while [ $# -gt 0 ]; do
    case "$1" in
      --version) version=${2:?--version needs a value}; shift 2 ;;
      --version=*) version=${1#*=}; shift ;;
      --dir) dir=${2:?--dir needs a value}; shift 2 ;;
      --dir=*) dir=${1#*=}; shift ;;
      --require-signature) require_sig=1; shift ;;
      -h|--help) usage; exit 0 ;;
      *) echo "install.sh: unknown argument $1" >&2; usage >&2; exit 2 ;;
    esac
  done

  fail() { echo "install.sh: $*" >&2; exit 1; }

  need() { command -v "$1" >/dev/null 2>&1 || fail "$1 is required"; }
  need curl
  need tar
  need uname

  case "$(uname -s)" in
    Linux) os=linux ;;
    Darwin) os=darwin ;;
    *) fail "unsupported OS $(uname -s); download a release from https://github.com/$repo/releases" ;;
  esac
  case "$(uname -m)" in
    x86_64|amd64) arch=amd64 ;;
    aarch64|arm64) arch=arm64 ;;
    *) fail "unsupported architecture $(uname -m)" ;;
  esac

  if command -v sha256sum >/dev/null 2>&1; then
    sha256() { sha256sum "$1" | cut -d' ' -f1; }
  elif command -v shasum >/dev/null 2>&1; then
    sha256() { shasum -a 256 "$1" | cut -d' ' -f1; }
  else
    fail "sha256sum or shasum is required to check the download"
  fi

  if [ "$version" = "latest" ]; then
    [ -z "${TYPHON_DOWNLOAD_BASE:-}" ] || fail "TYPHON_DOWNLOAD_BASE needs --version"
    # The latest release's URL redirects to its tag.
    url=$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/$repo/releases/latest") ||
      fail "cannot find the latest release of $repo"
    version=${url##*/}
    case "$version" in v[0-9]*) ;; *) fail "no release of $repo is published yet" ;; esac
  fi
  case "$version" in v*) ;; *) version="v$version" ;; esac
  plain=${version#v}

  archive="typhon_${plain}_${os}_${arch}.tar.gz"
  base="https://github.com/$repo/releases/download/$version"
  mirror=0
  if [ -n "${TYPHON_DOWNLOAD_BASE:-}" ]; then
    base=$TYPHON_DOWNLOAD_BASE
    mirror=1
  fi

  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT INT TERM

  echo "Downloading typhon $version for $os/$arch"
  curl -fsSL -o "$tmp/$archive" "$base/$archive" || fail "cannot download $base/$archive"
  curl -fsSL -o "$tmp/checksums.txt" "$base/checksums.txt" || fail "cannot download checksums.txt"

  if [ "$mirror" = 1 ]; then
    [ "$require_sig" = 0 ] || fail "--require-signature cannot be used with TYPHON_DOWNLOAD_BASE"
    echo "Mirror download: checking the SHA-256 only"
  elif command -v cosign >/dev/null 2>&1; then
    curl -fsSL -o "$tmp/checksums.txt.sigstore.json" "$base/checksums.txt.sigstore.json" ||
      fail "cannot download the signature checksums.txt.sigstore.json"
    cosign verify-blob --bundle "$tmp/checksums.txt.sigstore.json" \
      --certificate-identity "https://github.com/$repo/.github/workflows/release.yml@refs/tags/$version" \
      --certificate-oidc-issuer https://token.actions.githubusercontent.com \
      "$tmp/checksums.txt" >"$tmp/cosign.log" 2>&1 || {
      cat "$tmp/cosign.log" >&2
      fail "the signature on checksums.txt does not verify"
    }
    echo "Signature on checksums.txt verified"
  elif [ "$require_sig" = 1 ]; then
    fail "--require-signature needs cosign on the PATH (https://docs.sigstore.dev/cosign/system_config/installation/)"
  else
    echo "cosign not found: checking the SHA-256 only"
  fi

  want=$(awk -v f="$archive" '$2 == f { print $1 }' "$tmp/checksums.txt")
  [ -n "$want" ] || fail "checksums.txt has no entry for $archive"
  got=$(sha256 "$tmp/$archive")
  [ "$got" = "$want" ] || fail "SHA-256 of $archive is $got, checksums.txt says $want"
  echo "SHA-256 verified"

  tar -xzf "$tmp/$archive" -C "$tmp" typhon

  if [ -w "$dir" ] || { [ ! -e "$dir" ] && mkdir -p "$dir" 2>/dev/null; }; then
    install -m 0755 "$tmp/typhon" "$dir/typhon"
  else
    echo "Installing to $dir with sudo"
    sudo mkdir -p "$dir"
    sudo install -m 0755 "$tmp/typhon" "$dir/typhon"
  fi

  echo "Installed $("$dir/typhon" version)"
  case ":$PATH:" in
    *":$dir:"*) ;;
    *) echo "Add $dir to your PATH to run typhon by name." ;;
  esac
}

main "$@"
