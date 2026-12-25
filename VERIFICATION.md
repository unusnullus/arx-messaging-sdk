# Verify an ARX release

Use the original distribution file and a Git clone of this SDK. The verifier
keeps the file on your computer. It reads release metadata and the matching
JSON attachment from [SDK Releases](https://github.com/unusnullus/arx-messaging-sdk/releases).
It sends no file contents, local paths or file hashes to GitHub.
Only release attachments can redirect, and only to GitHub's HTTPS file servers.
The release listing and live Web checks reject redirects.

## Quick start

Install Python 3.9 or later, Git and the tools for your platform below. Use
a full clone so Git can read older SDK commits. A downloaded source ZIP
does not contain Git history.

```sh
git clone https://github.com/unusnullus/arx-messaging-sdk.git
cd arx-messaging-sdk
python3 scripts/verify_release.py ~/Downloads/ARX.apk
```

Replace the example path with your file. The command matches the archive
SHA-256 against published reports locally, then checks the exact distribution,
version and contents. Add `--revision` with the full SDK commit from **About**
to pin your expected revision independently of the report. You can also set
`--profile` and `--version` to check a particular distribution and build.

If automatic lookup is unavailable, download the JSON listed under your
distribution in the release notes. Pass the file directly for an offline check.

```sh
python3 scripts/verify_release.py ~/Downloads/ARX.apk --report ~/Downloads/report.json
```

A local report is an input you choose to trust. Obtain it from the official
SDK repository. The command checks consistency with that report and the
specified SDK commit. It does not authenticate the publisher or validate
the application signing certificate.

For example, a matching APK with an earlier report prints these results
alongside its distribution, version and SDK commit.

```text
MATCH  Archive SHA-256 agrees with report
MATCH  Signal components agree with SDK prebuilts
PARTIAL  Legacy report has no SDK package source digests.
```

## Understanding the result

| Check | What a match means |
| --- | --- |
| Archive | The SHA-256 of your entire file equals the digest in the report. |
| Signal components | The packaged Signal bridge matches the prebuilt files in the SDK commit under the platform rules below. The verifier also checks the loader manifest for native packages. |
| SDK sources | The five package digests computed from Git agree with the inputs recorded by the build in a version 2 report. |

The SDK source comparison covers `comm_pipe`, `signal_crypto`,
`signal_secure_messenger`, `pipe_log` and `arx_signal_rust`. Flutter compiles
Dart code together with the application. This check relies on the build's
record of its inputs. It cannot extract the compiled Dart packages,
prove how the client uses them or reproduce the Rust build from source.

| Exit code | Meaning |
| --- | --- |
| 0 | All three checks matched. |
| 1 | Verification failed. Check the file, report, selected revision and platform tools. |
| 2 | Partial or unavailable. Read the output to see which checks ran. |

Earlier reports (version 1) contain archive and component hashes only. A
matching file still gives `PARTIAL` because those reports lack package digests.
A missing report can also mean the file was repackaged or modified. Automatic
lookup searches up to 1,000 recent releases. Use `--report` for older releases
or if GitHub limits requests. Use `git fetch origin` if a commit is missing.

## Files and tools

| Distribution | Input and comparison |
| --- | --- |
| Website and GrapheneOS | Original APK. Android SDK Build Tools 35.0.0 and the NDK version pinned in `packages/arx_signal_rust/prebuilt/manifest.json` at the reported revision. Set `ANDROID_HOME` or use `--android-home`. Checks every expected ABI, applying the NDK symbol stripping step if needed. |
| Android bundle | Original AAB with the same Android tools. Google Play splits are different files. |
| iOS | Original IPA on macOS with Xcode command line tools. Checks the arm64 framework. |
| macOS | Original PKG on macOS with Xcode command line tools and `pkgutil`. Checks arm64 and x86_64 separately. |
| Linux | Original x64 or arm64 DEB with `bsdtar` and GNU binutils for the target. For a cross-check use e.g. `--linux-strip aarch64-linux-gnu-strip`. |
| Windows | Original portable ZIP. Checks the executable version, loader and Signal DLL. |
| Web | Original site ZIP. Checks `version.json`, the JavaScript loader and the WebAssembly module. |

Apple framework comparison normalizes the reference install name and applies
the same temporary ad hoc signature to both copies. Original files stay
unchanged. This explains why a successful comparison can show different
raw SDK and packaged digests. Android and Linux may strip symbols during
packaging.

## When the original archive is unavailable

Stores may re-sign or repackage uploads. A store installation, an EXE, a DMG
or a running website cannot be compared as if it were the original CI archive.
Some distributions have no published report. The following checks are partial.

* **Sources only.** With a version 2 report, compare the five source digests
  without an application file.
* **Selected components.** Supply the installed Windows folder containing
  `arx_pro.exe`, a macOS `.app`, or a local copy of the Web files preserving
  `version.json`, `arx_signal/arx_signal_web.js` and
  `arx_signal/arx_signal_web_bg.wasm`. The component hashes must agree with
  the chosen report. This does not verify the whole installation or live site.

```sh
python3 scripts/verify_release.py --report report.json
python3 scripts/verify_release.py ./site --report web.json
```

If no report exists, specify the trusted SDK revision, distribution profile
and version yourself. This checks only the Signal components. Run
`python3 scripts/verify_release.py --help` for the supported profiles.

```sh
python3 scripts/verify_release.py ./arx-messenger --component-only \
  --profile windows-zip --version "$APP_VERSION" --revision "$SDK_SHA"
```

To compare the live browser components with a specific Web report, use
the following command. It fetches three files from `https://app.arx.pro`
without executing them. A newer deployment may have different bytes.
Multiple releases can share a Web version. Select the report for the
intended ARX release. The result remains partial even when the files match.

```sh
python3 scripts/verify_release.py --web --report web.json
```

## Recording build inputs

The build verifier prints only public report fields by default. Use
`--public-report-dir` to write the distribution JSON and Markdown in a new
directory. Private CI can request `--internal-output --app-revision "$APP_SHA"`
to keep a separate record on stdout. It contains the application commit,
archive name and internal component metadata. Never publish that output,
build logs or the package configuration.

The build resolves all runtime packages from one pinned Git checkout.
Immediately before compilation, verify the host lockfile and dependency
overrides, then record the actual Pub paths and file contents with the SDK
helper. The output contains only the revision, digest scheme and package
digests. Keep the record with the build that generated it.

```sh
python3 scripts/sdk_sources.py --sdk "$SDK_CHECKOUT" --revision "$SDK_SHA" \
  --package-config "$APP_PACKAGE_CONFIG" > sources.json
```

Use the resolved SDK checkout as `SDK_CHECKOUT` and the application's
`.dart_tool/package_config.json` as `APP_PACKAGE_CONFIG`. The helper checks the five resolved package paths and rejects
missing, redirected, extra or changed files in the measured source set. Pass the saved record
with `--source-record sources.json` to `scripts/verify_packaged_signal.py`
when generating the distribution report. The comparison against Git must
succeed before a version 2 report can be written. Omission produces the
legacy format. Never reconstruct historical build inputs from a later checkout.

### Digest scheme `arx-package-sources-v1`

Each package includes its `pubspec.yaml` and all files under `lib/` and
`hook/`, including generated bindings and the bundled Web files. For
`rust/` and `web/`, include `src/`, `.cargo/`, `Cargo.toml`, `Cargo.lock`,
`build.rs` and `rust-toolchain.toml` when present. Tests outside these paths,
examples, build outputs and the development-only test support package are
outside this digest. Native prebuilts are checked separately.

Sort the package-relative paths by UTF-8 bytes with forward slashes.
For each path append its UTF-8 bytes, one zero byte and the raw 32-byte
SHA-256 of the file contents. Hash the concatenation with SHA-256 and
encode it as lowercase hexadecimal. File bytes must match Git exactly.
The verifier reads the specified commit without switching branches. When
the checkout is already at that revision it also compares local source files.
