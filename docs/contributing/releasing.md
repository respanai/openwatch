# Releasing OpenWatch SDKs

OpenWatch publishes six pure-native SDKs under a single coordinated version (`vX.Y.Z` or `vX.Y.Z-alpha.N`):

| SDK | Registry | Package / Coordinate | Version Format |
|---|---|---|---|
| **Python** | PyPI | `openwatch` | `0.1.0a4` (PEP 440) |
| **TypeScript** | npm | `openwatch` | `0.1.0-alpha.4` |
| **Rust** | crates.io | `openwatch` | `0.1.0-alpha.4` |
| **Java 17+** | Maven Central & GitHub Packages | `dev.openwatch:openwatch` | `0.1.0-alpha.4` |
| **Go** | Go Module Proxy (`pkg.go.dev`) | `github.com/respanai/openwatch/go` | tag `go/v0.1.0-alpha.4` |
| **C++17** | GitHub Tag / CMake `FetchContent` | `respanai/openwatch` (`cpp/`) | tag `v0.1.0-alpha.4` |

## One-Time Registry Setup

1. **PyPI (`openwatch` and `openwatch-media`)**
   - Configure PyPI Trusted Publishing for `respanai/openwatch`, workflow `release.yml`, environment `pypi`.
2. **npm (`openwatch` and `openwatch-media`)**
   - Configure trusted publishing for each npm package with repository `respanai/openwatch`, workflow `release.yml`, environment `npm` and publish permission. The default npm tag is `latest`, including during the initial alpha series.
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

## Cutting a Release

1. Verify that the SDK versions match:
   - `python/src/openwatch/_version.py` and the media extra in `python/pyproject.toml` (`0.1.0a4`)
   - `js/package.json` & `js/src/version.ts` (`0.1.0-alpha.4`)
   - `rust/Cargo.toml` (`0.1.0-alpha.4`)
   - `java/pom.xml` (`0.1.0-alpha.4`)
   - `cpp/CMakeLists.txt` (numeric `0.1.0`, full SDK version `0.1.0-alpha.4`)
2. (Optional) Trigger **Actions → Release SDKs → Run workflow (`dry_run: true`)** to verify all builds without publishing.
3. Push the root version tag. The workflow creates the matching Go module tag on the same commit.

```bash
git tag v0.1.0-alpha.4
git push origin v0.1.0-alpha.4
```

GitHub Actions (`.github/workflows/release.yml`) will verify version parity, build every package, publish to all configured registries, and create the GitHub Release.


The worker matrix builds Windows, macOS and Linux archives and Python wheels for x64 and ARM64. The npm media package includes all six workers. SDK packages are tested with the local media packages before publishing. The release includes the ZIP files, Debian and Cerbero sources, and SHA-256 checksums. If updating GStreamer, update the source URL and checksums together.

To retry a single registry, select the existing version tag in **Release SDKs**, disable the dry run, and choose the corresponding target. Check the individual publish steps for skipped registries. For example, after configuring npm credentials, run

```bash
gh workflow run release.yml --ref v0.1.0-alpha.4 -f dry_run=false -f target=npm
```
