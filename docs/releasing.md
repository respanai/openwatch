# Releasing OpenWatch SDKs

OpenWatch publishes six pure-native SDKs under a single coordinated version (`vX.Y.Z` or `vX.Y.Z-alpha.N`):

| SDK | Registry | Package / Coordinate | Version Format |
|---|---|---|---|
| **Python** | PyPI | `openwatch` | `0.1.0a3` (PEP 440) |
| **TypeScript** | npm | `openwatch` | `0.1.0-alpha.3` |
| **Rust** | crates.io | `openwatch` | `0.1.0-alpha.3` |
| **Java 17+** | Maven Central & GitHub Packages | `dev.openwatch:openwatch` | `0.1.0-alpha.3` |
| **Go** | Go Module Proxy (`pkg.go.dev`) | `github.com/respanai/openwatch/go` | tag `go/v0.1.0-alpha.3` |
| **C++17** | GitHub Tag / CMake `FetchContent` | `respanai/openwatch` (`cpp/`) | tag `v0.1.0-alpha.3` |

## One-Time Registry Setup

1. **PyPI (`openwatch`)**
   - Configure PyPI Trusted Publishing for `respanai/openwatch`, workflow `release.yml`, environment `pypi`.
2. **npm (`openwatch`)**
   - Add a granular npm publish token for the package as `NPM_TOKEN` in GitHub Actions secrets.
3. **crates.io (`openwatch`)**
   - Generate a publish API token on crates.io and add `CARGO_REGISTRY_TOKEN` to GitHub Actions Secrets.
4. **Maven Central (`dev.openwatch:openwatch`)**
   - Sign in to [central.sonatype.com](https://central.sonatype.com/) and add namespace `dev.openwatch`.
   - Add the requested TXT verification record to `openwatch.dev` DNS.
   - Generate a Central Portal user token and GPG signing key, then add these GitHub Actions Secrets:
     - `MAVEN_CENTRAL_USERNAME`
     - `MAVEN_CENTRAL_PASSWORD`
     - `GPG_PRIVATE_KEY` (ASCII-armored private key: `gpg --armor --export-secret-keys <KEY_ID>`)
     - `GPG_PASSPHRASE`
   - Note: GitHub Packages publishing works automatically using `GITHUB_TOKEN` even before Maven Central secrets are configured.
5. **Go & C++17**
   - Zero registry accounts required — publishing is automatic on git tag push.

## Cutting a Release

1. Verify that the SDK versions match:
   - `python/src/openwatch/_version.py` (`0.1.0a3`)
   - `js/package.json` & `js/src/version.ts` (`0.1.0-alpha.3`)
   - `rust/Cargo.toml` (`0.1.0-alpha.3`)
   - `java/pom.xml` (`0.1.0-alpha.3`)
   - `cpp/CMakeLists.txt` (numeric `0.1.0`, full SDK version `0.1.0-alpha.3`)
2. (Optional) Trigger **Actions → Release SDKs → Run workflow (`dry_run: true`)** to verify all builds without publishing.
3. Tag and push both the root release tag and the Go submodule tag:

```bash
git tag v0.1.0-alpha.3
git tag go/v0.1.0-alpha.3
git push origin v0.1.0-alpha.3 go/v0.1.0-alpha.3
```

GitHub Actions (`.github/workflows/release.yml`) will verify version parity, build every package, publish to all configured registries, and create the GitHub Release.


To retry a single registry, select the existing version tag in **Release SDKs**, disable the dry run, and choose the corresponding target. Check the individual publish steps for skipped registries. For example, after configuring npm credentials, run

```bash
gh workflow run release.yml --ref v0.1.0-alpha.3 -f dry_run=false -f target=npm
```
