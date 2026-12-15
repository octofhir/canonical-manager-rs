# Changelog

All notable changes to `octofhir-canonical-manager` are recorded here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versioning follows [Semver](https://semver.org/).

## [Unreleased]

## [0.2.19] — 2026-12-15

### Fixed

- Follow dependencies in the published archive on the first install even
  when the registry index omits them, as for US Core 6.1.0 and 9.0.0.
  Reject conflicting dependency pins and use the manifest's FHIR release
  when registry metadata supplies a different default.
- Allow frozen restores from the official registry's exact Simplifier
  archive URL for the pinned package and version.
- Restore missing JSON resources from the file store when an in-memory
  extraction left only metadata in the package directory.

## [0.2.18] — 2026-12-15

### Added

- Check a single installed dependency graph with `assert_package_complete`
  or the entire SQLite store with `assert_store_complete`, without network access.

### Fixed

- Verify the full frozen graph and installed subset before fetching archives.
  Download only pinned URLs under configured registries, without redirects or
  live metadata. Verify every missing archive and manifest before inserting
  packages. New locks record the actual public artifact URL. Regenerate old
  locks in a clean store if they contain a guessed endpoint.
- Retry missing transitive dependencies of already installed roots.
  Refuse lockfile writes for incomplete graphs and retain local manifest edges.
  Materialise flat local resources alongside the package manifest.
- Terminate cyclic dependency walks through local overrides and registry
  packages. Release a package's install lock before visiting its dependencies.
- Use local manifests for CLI progress counts and load local overrides in
  callback installs. Record registry provenance for callback installs so
  their lockfiles include integrity and dependency information.

## [0.2.17] — 2026-12-15

### Fixed

- Rank named canonical matches by package priority and resource version.
  Mixed version formats now rank consistently across storage row orders.
- Treat complete SemVer pins as complete versions. Apply the same version
  path fallback policy to pinned and FHIR release scoped lookups.

### Changed

- Batch resolution reuses identical successful lookups within a call.
  Results retain input order and independent ownership. Misses are retried.
  Search metrics count actual lookups.

## [0.2.16]

### Added

- Resolve logical IDs within an installed package or a FHIR release.
- Share parsed resources through an optional bounded cache and expose
  resource version ordering to custom storage adapters.

### Fixed

- Honor pinned dependency versions across registry fallbacks and prefer
  exact pinned canonical matches over version paths.
- Mirror installs to the standard shared FHIR package layout when enabled.

## [0.2.15] — 2026-11-17

### Fixed

- Opening SQLite storage no longer drops every table on a schema-version
  mismatch. The silent wipe destroyed cached packages that offline
  consumers cannot re-fetch. A mismatch now fails with
  `StorageError::UnsupportedSchemaVersion` and leaves the data untouched;
  legacy databases carrying tables but no version marker are detected too.

### Added

- `fcm store reset` (and `SqliteStorage::reset`) — the explicit, opt-in
  path to drop and rebuild the storage schema after a version mismatch.
  Re-run install afterwards to repopulate packages.

## [0.2.14] — 2026-11-17

### Added

- `http` feature gating the core HTTP registry clients and TLS. Enabled by
  default, so existing consumers keep their behavior.

### Changed

- The manager no longer hard-wires `octofhir-canonical-core/http`; with
  `default-features = false, features = ["sqlite"]` the dependency graph drops
  reqwest, rustls and hyper (219 → 166 crates).

## [0.2.13] — 2026-11-04

### Fixed

- Registry search treats words as wildcards again: "us core" finds `hl7.fhir.us.core`. The
  catalog's `?name=` matches one substring, so the longest word is asked for and the names
  holding every word are kept.

## [0.2.12] — 2026-11-04

### Fixed

- A registry adapter supplied with `CanonicalManager::new_with_components` answers
  `list_registry_versions` and `search_registry` too. Since 0.2.11 such a manager no longer
  builds its own HTTP client, and both failed with "No registry adapter configured"; a server
  passing its `RegistryClient` lost package lookup and search.

### Added

- `AsyncRegistry::list_versions` and `AsyncRegistry::search_packages`, with defaults that
  report the registry cannot list or search; `RegistryClient` implements both.

## [0.2.11] — 2026-11-04

### Added

- Publish `octofhir-canonical-core` with opt-in HTTP and SQLite support for local
  package storage, canonical resolution and search without a network stack.
- Add `CanonicalManager::new_with_storage` for caller-provided local storage.

### Changed

- Keep the existing manager package as a compatibility facade, preserving all
  existing import paths, public error types, features and no-default HTTP behavior.
- Separate registry DTOs and progress contracts from the optional HTTP adapters.

### Fixed

- Avoid creating a dummy HTTP client when a caller supplies a registry adapter.
  Dispatch metadata requests through that adapter as well as downloads.
- Check offline, SQLite-only and full feature profiles independently in CI.

## [0.2.10] — 2026-11-04

### Changed

- Keep panic-reporting and tracing-subscriber dependencies inside the CLI feature;
  SQLite-only and custom-storage consumers no longer build the CLI support stack.
- Enable only the Tokio capabilities used by the library, with CLI and test runtime
  features declared separately. Remove unused anyhow and crossbeam-channel edges.
- Update private hashing, base64, random, directory, cache and SQLite dependencies;
  use the current metrics recorder API when the metrics feature is enabled.

### Fixed

- Require the CLI feature for the CLI binary, so SQLite-only builds remain usable.
- Report the Cargo package version from the CLI instead of a hard-coded 0.1.0.

## [0.2.9] — 2026-11-03

### Fixed

- `CanonicalManager::search()` built a new `SearchEngine` for every query, so its 5-minute
  result cache never served a second search: every lookup went to storage. Searches now run on
  the manager's engine, whose cache and text index are dropped whenever a package is added or
  removed (`SearchEngine::invalidate`).
- A search that names a resource type read the whole package index and filtered it in memory.
  Storages now filter by type themselves: `SearchStorage::get_cache_entries_of_types` (the default
  keeps the old behaviour; `SqliteStorage` filters in SQL).

### Added

- `SearchQueryBuilder::with_engine`, to run searches on a shared engine.

## [0.2.8] — 2026-11-02

### Fixed

- `resolve("url|version")` returned the resource stored under `url` whatever
  its version; a pinned version now resolves to that version (or the most
  recent completion of a partial one, `1.2` → `1.2.3`) or fails, and never
  goes through fuzzy matching or version fallback.
- Version candidates (`resolve` with a version, `resolve_with_version`) no
  longer include resources whose URL only shares the prefix
  (`…/ValueSet/codes-extra` for `…/ValueSet/codes`); a version path segment
  (`…/codes/1.0.0`) still counts.

## [0.2.7] — 2026-11-01

### Added

- `CanonicalManager::package_dir(name, version)`: the folder of an installed
  package, `<packages_dir>/<name>-<version>` with its files under `package/`.
  It is laid out from the content store on first use, linking files where the
  filesystem allows.

### Fixed

- Packages installed through the parallel pipeline (the default install path)
  had no folder in `packages_dir`, so the `~/.fhir/packages` mirror and
  `materialise_packages` skipped them silently. Both now lay the folder out
  from the store and log a warning when a package cannot be laid out.
- `package.json` is kept in the content store with the resources, so a laid
  out package has its manifest. Packages installed before this get a minimal
  `package.json` with the name and version.
- `remove_package` removes the package's folder too.

## [0.2.6] — 2026-11-01

### Fixed

- Registry URLs with a path but no trailing slash work: the package was
  appended without a `/` (`…/packageshl7.fhir.r6.core`). This also broke the
  default fallback, `https://packages2.fhir.org/packages`, for every package.
- Package metadata comes from the fallback registries when the primary does
  not have the package, as downloads already did. `hl7.fhir.r6.core` is only on
  packages2.fhir.org, so installing it failed while resolving dependencies.
- Metadata requests are retried on network errors, server errors and 429, with
  the same backoff as downloads; they were sent once.
- A package missing from a registry is reported as `name@version`, not as the
  metadata URL with `latest`.

## [0.2.5] — 2026-10-23

### Fixed

- Registry metadata that publishes only the singular `fhirVersion`
  (e.g. `hl7.fhir.r4b.core` → `"R4B"`) no longer falls back to `4.0.1`,
  which made R4B servers reject their own core package as R4.

## [0.2.4] — 2026-10-19

### Removed

- Removed the unused `zip` dependency and its transitive dependencies.

## [0.2.0] — 2026-05-07

Major P0+P1+P2 milestone bump. Registry rewrite, audit fixes, virtual
content-addressable store, deterministic lockfile, full CLI surface.
The trait surface (`PackageStore`, `SearchStorage`, `AsyncRegistry`,
`PackageInfo`, `ResourceIndex`, `ExtractedPackage`, `FhirResource`,
`FcmError`, `StorageError`) is unchanged from 0.1.26 — server-rs and
other custom-backend consumers should compile against this release
without source edits.

## Highlights

- **Virtual store** at `<cache_dir>/store/` with file-level CAS
  (SHA-256, 2-char fanout) and tarball CAS (Blake3). 50-IG synthetic
  benchmark shows **48.9 % disk savings** vs naïve copy.
- **Deterministic `fcm.lock`** — TOML, sorted-by-`(name, version)`,
  SHA-512 SRI per package, transitive deps captured from registry
  response. Byte-identical across machines.
- **`fcm install --frozen-lockfile`** mirrors pnpm: install fails on
  any drift in `(name, version, integrity, dependencies, resolved,
  fhir_version)` against the on-disk lockfile. Lockfile never mutated
  in frozen mode.
- **Concurrent install correctness** — `PackageInstallLock` (fs4
  advisory lock at `<store>/locks/<name>@<version>.lock`) wired into
  every install path with check-acquire-recheck. Eight concurrent
  `fcm install` of the same package now fetch the tarball exactly once.
- **CLI surface**: `fcm store {path,verify,gc,prune}`, `fcm
  materialize`, `fcm lock` plus `fcm install --frozen-lockfile`.
- **Performance**: full perf report at
  `docs/refactor/PERF_REPORT.md`; install hot path is
  3 × faster than 0.1.x on the `30pkg_50res` bench (16 s → 5 s with
  default settings, 16 s → 0.3 s when `durable_writes = false`).

## New configuration knobs

All have `#[serde(default)]` so existing `fcm.toml` files keep working.

| Key | Default | Effect |
|---|---|---|
| `[storage] fhir_cache_compat` | `false` | When `true`, mirror installed packages into `~/.fhir/packages/<name>-<version>/package/` so SUSHI / IG Publisher / Firely tooling pick them up. Files reflinked / hardlinked from CAS, no extra disk usage on supporting filesystems. |
| `[optimization] durable_writes` | `true` | When `false`, file-CAS skips `fsync` on every blob. Trades crash-recoverable durability for ~95 % faster blob inserts on APFS / ext4 / NTFS. SQLite WAL still keeps the index durable. |
| `[registry] parallel_downloads` | `16` | In-flight cap for `download_packages_parallel`. Raised from previously-hardcoded `8` based on `benches/download_parallelism.rs` measurement. |

## New API surface (additive)

All on `CanonicalManager` unless noted. Existing methods unchanged.

- `InstallOptions { frozen_lockfile, project_root }` +
  `install_packages_batch_with_options(specs, opts)`. Default opts
  preserve legacy `install_packages_batch` semantics.
- `assert_lockfile_unchanged(project_root)` — public for CI gates.
- `build_lockfile() -> Lockfile`,
  `write_lockfile(project_root)` — generate + persist `fcm.lock`.
- `materialise_packages(project_root) -> MaterialiseReport` —
  link installed packages into `<project>/.fcm/modules/`.
- `populate_fhir_cache_all(target_root)`,
  `populate_fhir_cache_for_package(name, version, target)` —
  populate the cross-tool `~/.fhir/packages/` cache.
- `sqlite_storage_handle() -> Option<&Arc<SqliteStorage>>`
  (sqlite-feature only) — back door for callers that need
  CAS-aware helpers without growing the frozen `PackageStore` trait.
- `pub mod store` — `FileCas`, `BlobHash`, `Linker`,
  `LinkCapability`, `LinkerMode`, `PackageInstallLock`,
  `Lockfile`, `LockedPackage`, `MaterialiseReport`, `StorePaths`,
  `default_fhir_cache_root`, `populate_fhir_cache`,
  `materialise_dir`, `materialise_package`.
- `SqliteStorage::new_with_durability(config, durable)` — constructor
  variant honouring the `durable_writes` flag.
- `UnifiedStorage::new_with_durability(config, durable)` — same.
- `SqliteStorage::file_cas`, `record_tarball`, `get_tarball`,
  `verify_blobs`, `list_orphan_blobs`, `list_orphan_tarballs`,
  `delete_blob_rows`, `delete_tarball_rows` — exposed for the
  `fcm store` CLI subcommands.

## New error variant

- `StorageError::LockfileDrift { details }` — surfaced by
  `assert_lockfile_unchanged` and `--frozen-lockfile`.
  `StorageError` is not `#[non_exhaustive]`; downstream consumers with
  exhaustive matches must add an arm. Audited consumers (`server-rs`)
  pattern-match on a different `StorageError` and are unaffected.

## Removed

- The fully-async tar-extraction path in `PackageExtractor`
  (`async-tar` + `async-compression`). Bench showed it was 1.5–2.4 ×
  slower than blocking-tar inside `spawn_blocking` across the IG-size
  range, with no observed correctness benefit.
- Dropped dependencies: `async-tar`, `async-compression`, `tokio-util`.

## Storage migrations

- SQLite schema is **version 2** (single version, no v3). On startup,
  any pre-v2 database is dropped and recreated; packages re-resolve
  from the registry on the next install. The lockfile (if present)
  drives reproducibility.
- Old `~/.fcm/packages/storage.db` paths predating P1 are wiped on
  first run with a single `WARN` log line.

## Bench reproducers

```bash
cargo bench --bench cas
cargo bench --bench install
cargo bench --bench resolve
cargo bench --bench search
cargo bench --bench lockfile
cargo bench --bench linker
cargo bench --bench disk_usage
cargo bench --bench durable_writes
cargo bench --bench tar_extract
cargo bench --bench download_parallelism
```

See `docs/refactor/PERF_REPORT.md` for headline numbers and
methodology.
