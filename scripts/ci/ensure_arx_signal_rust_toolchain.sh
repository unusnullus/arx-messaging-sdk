#!/usr/bin/env bash
# AM-1809 — signal_crypto runs on Rust libsignal (packages/arx_signal_rust). The
# package's build hook compiles the crate with cargo the first time a test run
# or an app build needs the library, so every machine that runs
# `dart test` / `flutter test` / `flutter build` for a package that depends on
# signal_crypto needs:
#
#   - rustup, with the toolchain pinned in
#     packages/arx_signal_rust/rust/rust-toolchain.toml;
#   - protoc (libsignal's build script generates its protobuf code);
#   - on Linux, a C compiler and the C library's headers: cargo links every
#     build script and proc-macro for the build machine itself, with `cc`,
#     before it compiles anything for Android or the desktop (AM-4075: the
#     self-hosted android-runner had rustup and protoc but no `cc`).
#
# This script checks them and installs the pinned toolchain when rustup has not
# got it yet. In GitHub Actions it also installs what is missing, because the
# runner images differ (the ARC Linux runners carry no rustup, the hosted macOS
# ones no protoc): rustup-init and protoc at the versions pinned below, each
# checked against its published SHA-256 before it runs or is unpacked. On a
# developer machine a missing tool fails with the reason instead: a missing
# tool would otherwise surface as an opaque build-hook failure in the middle of
# a test run.
#
#   bash scripts/ci/ensure_arx_signal_rust_toolchain.sh
#
# In GitHub Actions it also puts the tools on PATH for the following steps.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CRATE_DIR="${REPO_ROOT}/packages/arx_signal_rust/rust"

# rustup-init, https://static.rust-lang.org/rustup/archive/<version>/<target>/rustup-init[.exe](.sha256)
RUSTUP_VERSION="1.28.2"
# protoc, https://github.com/protocolbuffers/protobuf/releases (the digests are the release assets').
PROTOC_VERSION="33.0"
PROTOC_HOME="${HOME}/.local/arx-protoc-${PROTOC_VERSION}"

fail() {
  echo "FAIL  [arx_signal_rust] $*" >&2
  exit 1
}

# Puts [dir] on PATH for this script and, in GitHub Actions, for later steps.
#
# On Windows this script runs in Git Bash, where $HOME is an MSYS path
# (/c/Users/...). GitHub prepends each GITHUB_PATH line to PATH as written, and
# a later step in PowerShell or cmd (`flutter build windows`, and the cargo it
# starts) cannot resolve an MSYS path, so the line must be the Windows form
# (AM-4075: protoc was "installed" and the spqr build script still found none).
use_path() {
  export PATH="$1:${PATH}"
  if [ -n "${GITHUB_PATH:-}" ]; then
    case "$(uname -s)" in
      MINGW* | MSYS* | CYGWIN*) cygpath -w "$1" >> "${GITHUB_PATH}" ;;
      *) echo "$1" >> "${GITHUB_PATH}" ;;
    esac
  fi
}

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

# Downloads [url] to [file] and fails unless its SHA-256 is [want].
fetch_verified() {
  local url="$1" file="$2" want="$3" got
  curl -fsSL --retry 3 --retry-delay 2 -o "${file}" "${url}"
  got="$(sha256_of "${file}")"
  [ "${got}" = "${want}" ] || fail "checksum mismatch for ${url}: expected ${want}, got ${got}"
}

host="$(uname -s)-$(uname -m)"

install_rustup() {
  local target sha exe=""
  case "${host}" in
    Linux-x86_64) target="x86_64-unknown-linux-gnu"; sha="20a06e644b0d9bd2fbdbfd52d42540bdde820ea7df86e92e533c073da0cdd43c" ;;
    Linux-aarch64) target="aarch64-unknown-linux-gnu"; sha="e3853c5a252fca15252d07cb23a1bdd9377a8c6f3efa01531109281ae47f841c" ;;
    Darwin-arm64) target="aarch64-apple-darwin"; sha="20ef5516c31b1ac2290084199ba77dbbcaa1406c45c1d978ca68558ef5964ef5" ;;
    Darwin-x86_64) target="x86_64-apple-darwin"; sha="9c331076f62b4d0edeae63d9d1c9442d5fe39b37b05025ec8d41c5ed35486496" ;;
    MINGW*-x86_64 | MSYS*-x86_64) target="x86_64-pc-windows-msvc"; sha="88d8258dcf6ae4f7a80c7d1088e1f36fa7025a1cfd1343731b4ee6f385121fc0"; exe=".exe" ;;
    *) fail "rustup is not installed and no pinned rustup-init exists for ${host}." ;;
  esac
  local tmp
  tmp="$(mktemp -d)"
  fetch_verified "https://static.rust-lang.org/rustup/archive/${RUSTUP_VERSION}/${target}/rustup-init${exe}" "${tmp}/rustup-init${exe}" "${sha}"
  chmod +x "${tmp}/rustup-init${exe}"
  # No default toolchain: the crate's rust-toolchain.toml names the one to install, below.
  "${tmp}/rustup-init${exe}" -y --no-modify-path --profile minimal --default-toolchain none >/dev/null
  rm -rf "${tmp}"
  echo "ok    [arx_signal_rust] installed rustup ${RUSTUP_VERSION} (${target})"
}

install_protoc() {
  local asset sha
  case "${host}" in
    Linux-x86_64) asset="linux-x86_64"; sha="d99c011b799e9e412064244f0be417e5d76c9b6ace13a2ac735330fa7d57ad8f" ;;
    Linux-aarch64) asset="linux-aarch_64"; sha="4b96bc91f8b54d829b8c3ca2207ff1ceb774843321e4fa5a68502faece584272" ;;
    Darwin-arm64) asset="osx-aarch_64"; sha="3cf55dd47118bd2efda9cd26b74f8bbbfcf5beb1bf606bc56ad4c001b543f6d3" ;;
    Darwin-x86_64) asset="osx-x86_64"; sha="e4e50a703147a92d1a5a2d3a34c9e41717f67ade67d4be72b9a466eb8f22fe87" ;;
    MINGW*-x86_64 | MSYS*-x86_64) asset="win64"; sha="3742cd49c8b6bd78b6760540367eb0ff62fa70a1032e15dafe131bfaf296986a" ;;
    *) fail "protoc is not installed and no pinned protoc exists for ${host}." ;;
  esac
  if [ ! -x "${PROTOC_HOME}/bin/protoc" ] && [ ! -x "${PROTOC_HOME}/bin/protoc.exe" ]; then
    local tmp
    tmp="$(mktemp -d)"
    fetch_verified \
      "https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-${asset}.zip" \
      "${tmp}/protoc.zip" "${sha}"
    mkdir -p "${PROTOC_HOME}"
    # bin/protoc and include/ (the well-known types protoc resolves beside itself).
    if command -v unzip >/dev/null 2>&1; then
      unzip -q -o "${tmp}/protoc.zip" -d "${PROTOC_HOME}"
    else
      # A runner image without unzip: python's zipfile drops the executable bit.
      python3 -m zipfile -e "${tmp}/protoc.zip" "${PROTOC_HOME}"
      chmod +x "${PROTOC_HOME}/bin/"protoc*
    fi
    rm -rf "${tmp}"
    echo "ok    [arx_signal_rust] installed protoc ${PROTOC_VERSION} (${asset})"
  fi
  use_path "${PROTOC_HOME}/bin"
}

if ! command -v rustup >/dev/null 2>&1 && [ ! -x "${HOME}/.cargo/bin/rustup" ]; then
  [ "${GITHUB_ACTIONS:-}" = "true" ] ||
    fail "rustup is not installed. Install it (https://rustup.rs) on this machine; the pinned toolchain then installs by itself."
  install_rustup
fi
if [ -d "${HOME}/.cargo/bin" ]; then
  use_path "${HOME}/.cargo/bin"
fi
command -v rustup >/dev/null 2>&1 || fail "rustup is not on PATH after its install."

if ! command -v protoc >/dev/null 2>&1 || [ "$(protoc --version)" != "libprotoc ${PROTOC_VERSION}" ]; then
  [ "${GITHUB_ACTIONS:-}" = "true" ] ||
    fail "protoc ${PROTOC_VERSION} is required. Install the pinned release and put its bin directory on PATH."
  install_protoc
fi
command -v protoc >/dev/null 2>&1 || fail "protoc is not on PATH after its install."
[ "$(protoc --version)" = "libprotoc ${PROTOC_VERSION}" ] || fail "protoc version mismatch after setup."

# Linux: cargo links build scripts and proc-macros for this machine with `cc`.
# Without it the crate fails deep inside `flutter build` ("linker `cc` not
# found"), after the whole code generation has run. In GitHub Actions a runner
# that lets us use sudo without a password gets build-essential (gcc, the C
# library's headers); one that does not fails here, with what to install.
if [ "$(uname -s)" = "Linux" ] && ! command -v cc >/dev/null 2>&1; then
  no_cc="no C compiler (\`cc\`) on this machine: cargo needs one to link build scripts."
  [ "${GITHUB_ACTIONS:-}" = "true" ] ||
    fail "${no_cc} Install build-essential (apt) or gcc."
  command -v apt-get >/dev/null 2>&1 && sudo -n true 2>/dev/null ||
    fail "${no_cc} The job cannot install it (it needs apt-get and sudo without a password): install build-essential on the runner machine itself."
  sudo -n apt-get update -q >/dev/null
  sudo -n env DEBIAN_FRONTEND=noninteractive apt-get install -y -q --no-install-recommends build-essential >/dev/null
  command -v cc >/dev/null 2>&1 || fail "${no_cc} build-essential was installed and \`cc\` is still not on PATH."
  echo "ok    [arx_signal_rust] installed build-essential ($(cc --version | head -1))"
fi

# `rustup show active-toolchain` succeeds only when the toolchain the crate
# pins is installed; `rustup toolchain install` without arguments installs the
# one rust-toolchain.toml names, with the targets it lists.
(
  cd "${CRATE_DIR}"
  rustup show active-toolchain >/dev/null 2>&1 || rustup toolchain install
  echo "ok    [arx_signal_rust] $(rustup show active-toolchain | head -1), $(protoc --version)"
)
