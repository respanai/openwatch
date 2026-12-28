# Releasing OpenWatch SDKs

OpenWatch publishes six SDKs under a single coordinated version (`vX.Y.Z` or `vX.Y.Z-alpha.N`):

| SDK | Registry | Package / Coordinate | Version Format |
|---|---|---|---|
| **Python** | PyPI | `openwatch` | `0.1.0a10` (PEP 440) |
| **TypeScript** | npm | `openwatch` | `0.1.0-alpha.10` |
| **Rust** | crates.io | `openwatch` | `0.1.0-alpha.10` |
| **Java 17+** | Maven Central & GitHub Packages | `dev.openwatch:openwatch` | `0.1.0-alpha.10` |
| **Go** | Go Module Proxy (`pkg.go.dev`) | `github.com/respanai/openwatch/go` | tag `go/v0.1.0-alpha.10` |
| **C++17** | GitHub Tag / CMake `FetchContent` | `respanai/openwatch` (`cpp/`) | tag `v0.1.0-alpha.10` |

## One-Time Registry Setup

1. **PyPI (`openwatch` and `openwatch-media`)**
   - Configure PyPI Trusted Publishing for `respanai/openwatch`, workflow `release.yml`. Use `pypi` for `openwatch-media` and `pypi-sdk` for `openwatch`. These jobs must use distinct environments to keep their publishing credentials separate.
2. **npm (eight packages)**
   - Register `openwatch`, `openwatch-media` and the six `openwatch-media-<os>-<cpu>` packages. Use `darwin`, `linux` and `win32` for the OS and `arm64` and `x64` for the CPU.
   - Configure trusted publishing for each npm package with repository `respanai/openwatch`, workflow `release.yml`, environment `npm` and publish permission. Enable **Allow npm dist-tag** only for `openwatch` and `openwatch-media`. Keep publish-only permissions on all six platform packages. The default npm tag is `latest`, including during the initial alpha series. After the registry confirms all eight tarballs, alpha releases also update and verify the two `alpha` tags. Retrying the original run can repair a missing tag even if every tarball was already published.
3. **crates.io (`openwatch`)**
   - Generate a publish API token on crates.io and add `CARGO_REGISTRY_TOKEN` to GitHub Actions Secrets.
4. **Maven Central (`dev.openwatch:openwatch`)**
   - Sign in to [central.sonatype.com](https://central.sonatype.com/) and add namespace `dev.openwatch`.
   - Add the requested TXT verification record to `openwatch.dev` DNS.
   - Generate a Central Portal user token and GPG signing key, then add these GitHub Actions secrets in the `central` environment restricted to `v*` tags. Rotate the Portal credentials before they expire.
     - `MAVEN_CENTRAL_USERNAME`
     - `MAVEN_CENTRAL_PASSWORD`
     - `GPG_PRIVATE_KEY` (ASCII-armored private key: `gpg --armor --export-secret-keys <KEY_ID>`)
     - `GPG_PASSPHRASE`
   - GitHub Packages uses the built-in `GITHUB_TOKEN`. Central signs the JARs and POM from the verified build and waits for publication.
5. **Go & C++17**
   - Zero registry accounts required — publishing is automatic on git tag push.

## Respan dependencies

The OpenWatch clients delegate Span-03 requests, streaming, reconnection, result delivery and media input to the [Respan SDKs](https://github.com/respanai/respan). Keep public OpenWatch names, configuration and examples in this repository. Fix protocol behavior in Respan first, publish it and test the OpenWatch adapters against those published packages.

Check the Python and npm manifests, Go module, Cargo manifests, Maven POM and CMake archive checksum when updating Respan. Its versions are independent of the OpenWatch version. Remove local dependency overrides before running the release checks. For offline deployments, set `OPENWATCH_MEDIA_BIN` to the installed worker if the new SDK cache is empty.

## Cutting a Release

1. Verify that the SDK versions match:
   - `python/src/openwatch/_version.py` and the media dependency in `python/pyproject.toml` (`0.1.0a10`)
   - `js/package.json`, `js/package-lock.json` and `js/src/version.ts` (`0.1.0-alpha.10`)
   - `rust/Cargo.toml` and `rust/Cargo.lock` (`0.1.0-alpha.10`)
   - `java/pom.xml` (`0.1.0-alpha.10`)
   - `cpp/CMakeLists.txt` (numeric `0.1.0`, full SDK version `0.1.0-alpha.10`)
2. Run the six SDK test suites on the intended commit before pushing tags. C++ consumers can use the root tag as soon as it is pushed. The release workflow repeats these tests before building new packages and blocks registry publication if any suite fails.
3. (Optional) Trigger **Actions → Release SDKs → Run workflow (`dry_run: true`)** to verify all builds without publishing.
4. Push the root version tag. The workflow creates the matching Go module tag on the same commit.

```bash
git tag "v${VERSION:?Set VERSION to the new SDK version without the v prefix}"
git push origin "v$VERSION"
```

GitHub Actions (`.github/workflows/release.yml`) will verify version parity, build every package, publish to all configured registries, and create the GitHub Release.


The worker matrix builds Windows, macOS and Linux archives and Python wheels for x64 and ARM64. The workflow tests `npm install openwatch` against a local registry for all six targets. It verifies that only one runtime tarball downloads and runs a capture test on the runner. It publishes the six platform packages first, then the loader with exact-version optional dependencies, then the SDK. Use the original run ID to resume an interrupted publication with identical tarballs. The release includes the ZIP files, Debian and Cerbero sources, and SHA-256 checksums. If updating GStreamer, update the source URL and checksums together.

To retry a single registry, select the existing version tag in **Release SDKs**, disable the dry run, and choose the corresponding target. Check the individual publish steps for skipped registries. For example, after configuring npm credentials, run

```bash
gh workflow run release.yml --ref "v${VERSION:?Set VERSION to the release to retry}" -f dry_run=false -f target=npm
```

For a failed npm or Python SDK upload, select `main`, set `dry_run` to false,
choose `npm` or `pypi`, and enter the original failed release's numeric Actions
run ID in `retry_run`. The workflow checks the run, tag, commit and current version
before using the original package artifacts. This retry only publishes the selected
SDK artifacts. It does not rebuild or move a release tag.

A new npm package needs its first publication and a trusted publisher registration.
[Validate that publisher](https://docs.npmjs.com/trusted-publishers/) with a successful
workflow publication within 48 hours. When rotating Maven credentials, keep both
values in the `central` environment and retain the `v*` tag restriction.
