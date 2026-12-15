<p align="center"><img src=".github/banner.png" alt="octo/canonical-manager — FHIR packages, resolved by canonical URL" width="100%"></p>

<p align="center"><b>Install FHIR Implementation Guide packages, then resolve and search their resources by canonical URL.</b></p>

<p align="center">
  <a href="https://github.com/octofhir/canonical-manager-rs/actions/workflows/ci.yml"><img src="https://github.com/octofhir/canonical-manager-rs/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://crates.io/crates/octofhir-canonical-manager"><img src="https://img.shields.io/crates/v/octofhir-canonical-manager.svg" alt="crates.io"></a>
  <a href="https://docs.rs/octofhir-canonical-manager"><img src="https://docs.rs/octofhir-canonical-manager/badge.svg" alt="docs.rs"></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg" alt="License: MIT OR Apache-2.0"></a>
</p>

A library-first solution for managing FHIR Implementation Guide packages, providing fast canonical URL resolution and resource search capabilities.

## Features

- 📦 **Package Management**: Install, update, and remove FHIR packages from registries
- 🔍 **Fast Resolution**: canonical URL resolution backed by SQLite B-tree indexes
- 🔎 **Advanced Search**: Query FHIR resources by type, package, and other criteria
- 🔧 **Search Parameters**: Retrieve FHIR SearchParameter definitions by resource type
- 🗄️ **Flexible Storage**: SQLite backend (optional) or bring your own storage implementation
- 🏗️ **Library First**: Clean trait-based API for embedding in your applications
- 🖥️ **CLI Tool**: Optional command-line interface for interactive use
- 🌐 **Registry Support**: Compatible with standard FHIR package registries
- ⚡ **Async/Await**: Built with modern async Rust for performance
- 🔄 **Multi-Version**: Support multiple FHIR versions simultaneously
- 📁 **Local Packages**: Load packages from local directories

## Cargo Features

This crate supports several optional features:

- **`sqlite`** (enabled by default through `cli`): Enables SQLite storage backend
  - Provides `SqliteStorage` implementation
  - Required for `CanonicalManager::new()` and `UnifiedStorage::new()`
  - If disabled, you must provide your own storage via trait implementations

- **`cli`** (included in default): Enables the command-line interface
  - Automatically enables the `sqlite` feature
  - Provides the `octofhir-fcm` binary and its panic reporting and tracing setup

- **`fuzzy-search`**: Enables fuzzy matching for canonical URL resolution
- **`metrics`**: Enables performance metrics collection

### Default Features

The default feature set is `cli`, which also enables `sqlite`. To use the library without SQLite:

```toml
[dependencies]
octofhir-canonical-manager = { version = "0.2", default-features = false }
```

To use with only the SQLite storage (no CLI):

```toml
[dependencies]
octofhir-canonical-manager = { version = "0.2", default-features = false, features = ["sqlite"] }
```

## Quick Start

### Library Usage

Add to your `Cargo.toml`:

```toml
[dependencies]
octofhir-canonical-manager = "0.2"
tokio = { version = "1.0", features = ["full"] }
```

Basic usage:

```rust
use octofhir_canonical_manager::{CanonicalManager, FcmConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Load configuration
    let config = FcmConfig::load().await?;
    let manager = CanonicalManager::new(config).await?;
    
    // Install a FHIR package
    manager.install_package("hl7.fhir.us.core", "6.1.0").await?;
    
    // Resolve a canonical URL
    let resolved = manager.resolve(
        "http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient"
    ).await?;
    
    println!(
        "Found {}/{} in {}",
        resolved.resource.resource_type, resolved.resource.id, resolved.package_info.name
    );
    
    // Search for resources (search() is async and returns a query builder)
    let results = manager.search()
        .await
        .resource_type("StructureDefinition")
        .package("hl7.fhir.us.core")
        .execute()
        .await?;
        
    println!("Found {} structure definitions", results.total_count);
    
    // Get search parameters for a resource type
    let search_params = manager.get_search_parameters("Patient").await?;
    println!("Found {} search parameters for Patient", search_params.len());
    
    Ok(())
}
```

### Custom Storage Backend

If you want to use a different storage backend (PostgreSQL, MongoDB, etc.), you can implement the `PackageStore` and `SearchStorage` traits:

```rust
use octofhir_canonical_manager::{
    CanonicalManager, FcmConfig,
    PackageStore, SearchStorage,
};
use std::sync::Arc;

// Implement the PackageStore trait for your storage
struct MyPostgresStorage {
    // Your storage fields
}

#[async_trait::async_trait]
impl PackageStore for MyPostgresStorage {
    // Implement required methods
    async fn add_package(&self, package: &ExtractedPackage) -> Result<()> {
        // Your implementation
    }

    async fn remove_package(&self, name: &str, version: &str) -> Result<bool> {
        // Your implementation
    }

    async fn find_resource(&self, canonical_url: &str) -> Result<Option<ResourceIndex>> {
        // Your implementation
    }

    async fn list_packages(&self) -> Result<Vec<PackageInfo>> {
        // Your implementation
    }
}

#[async_trait::async_trait]
impl SearchStorage for MyPostgresStorage {
    // Implement required methods
    // See trait definition for all required methods
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = FcmConfig::default();
    let storage = Arc::new(MyPostgresStorage::new());
    let registry = Arc::new(MyCustomRegistry::new());

    let manager = CanonicalManager::new_with_components(
        config,
        storage.clone(),  // PackageStore
        registry,          // AsyncRegistry
        storage,           // SearchStorage
    ).await?;

    // Use manager as normal
    Ok(())
}
```

For a custom `SearchStorage` backend, filter by canonical URL and requested
FHIR release, then apply package priority. Within the winning priority, use
`rows.into_iter().max_by(|a, b| a.compare_version(b))` on the matching
`ResourceIndex` rows before loading the selected body. With business versions
`1.5`, `1.9.0`, and `v2.0.0`, the winner is `v2.0.0` in every row order.
A SQL `LIMIT 1` before this comparison can hide the winner.

### CLI Usage

Install the CLI and verify that your shell can find it.

```bash
cargo install --locked octofhir-canonical-manager --bin octofhir-fcm
command -v octofhir-fcm
octofhir-fcm --version
```

Cargo normally installs the binary in `$CARGO_HOME/bin` (by default
`~/.cargo/bin`). From a checkout, `cargo build --locked --bin octofhir-fcm`
creates `target/debug/octofhir-fcm`.

Use `name@version` for one package. To install the packages declared in
`fcm.toml`, run `octofhir-fcm install --all`. Without a configuration file,
the default package directory is `~/.fcm/packages`. The optional
`octofhir-fcm init` command creates a project configuration that uses
`.fcm/packages` under the working directory.

By default FCM keeps resource bodies in the content-addressable store.
To share extracted JSON with other FHIR tools, set `fhir_cache_compat = true`
in the existing `[storage]` section before installing. FCM mirrors new registry
installs and their dependencies into both cache layouts.

- The shared cache uses `~/.fhir/packages/<name>#<version>/package/`.
  FCM leaves existing shared entries untouched.
- The legacy path is `~/.fhir/packages/<name>-<version>/package/`.

For example, installing `hl7.fhir.us.core@7.0.0` exposes its manifest at
`~/.fhir/packages/hl7.fhir.us.core#7.0.0/package/package.json`.
Use CLI 0.2.16 or later for shared cache support, including single-package installs.

An exact dependency such as `4.0.1` requires that release. If the primary
registry lacks it, FCM checks the configured fallbacks. An explicit range
such as `^4.0.1` allows a newer compatible release.

```bash
# Install a specific package and its dependencies
octofhir-fcm install hl7.fhir.us.core@7.0.0

# Search resources
octofhir-fcm search "Patient" --resource-type StructureDefinition

# Get search parameters for a resource type
octofhir-fcm search-params Patient
octofhir-fcm search-params Patient --format json
octofhir-fcm search-params Patient --format csv

# Resolve canonical URLs
octofhir-fcm resolve "http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient"

# List installed packages
octofhir-fcm list
```

## Configuration

Create a `fcm.toml` configuration file:

```toml
[registry]
url = "https://packages.fhir.org"
timeout = 60
retry_attempts = 5

[[packages]]
name = "hl7.fhir.r4.core"
version = "4.0.1"
priority = 1

[storage]
cache_dir = ".fcm/cache"
packages_dir = ".fcm/packages"
max_cache_size = "2GB"
fhir_cache_compat = false  # Set to true before installing to share JSON with other FHIR tools.

# Optimization settings (SQLite handles indexing automatically)
[optimization]
# Parallel processing
parallel_workers = 8
batch_size = 100

# Change detection
enable_checksums = true
checksum_algorithm = "blake3"
checksum_cache_size = 10000

# Performance monitoring
enable_metrics = true
metrics_interval = "30s"
```

### Check installed packages in CI

Run these commands from the directory containing the example `fcm.toml`.
Keep `packages_dir` project-local because `lock` records **every installed
package** in the selected store, including transitive dependencies and
packages installed manually.

```bash
octofhir-fcm install --all
octofhir-fcm list
octofhir-fcm lock
```

Review and commit `fcm.toml` and `fcm.lock` together. In CI, start with a
clean project store and run the following from the same project directory.

```bash
octofhir-fcm install --all --frozen-lockfile
```

The command checks the entire committed graph and installed subset before
downloading anything. Missing packages must belong to the requested graph.
It downloads each archive directly from the public URL pinned in the lock,
under a configured registry, without metadata requests or redirects.
For the default `https://packages.fhir.org` index this also allows the exact
`https://packages.simplifier.net/<name>/<version>` URL for each pinned archive.
All missing archives must pass SHA-512, identity, FHIR release and dependency
checks before the packages enter the SQLite store. Frozen installs leave
`fcm.lock` unchanged.

For a clean restore, use 0.2.19 or later. Versions before 0.2.18
may have recorded a guessed endpoint. Missing local overrides, private URLs,
signed query strings and custom stores cannot be restored this way. Existing
local entries can be checked against their stored manifests without HTTP.
The library exposes `assert_package_complete(name, version)` for one installed
graph and `assert_store_complete()` for the whole SQLite store.

If CI reports an unexpected package, use `octofhir-fcm list` to check for
leftovers in a restored store. With the example configuration, cache
`.fcm/packages` and `.fcm/cache` together and key the cache on both
`fcm.toml` and `fcm.lock`. After an intentional dependency change, repeat
the first three commands in a clean project store and review the diff.

### Compare two implementation guide releases

The version after `|` in a canonical URL selects a resource's business
version. Two releases of an implementation guide can publish different
content under the same URL and business version.

For a comparison, create two project directories with separate `fcm.toml`,
`fcm.lock`, `packages_dir` and `cache_dir` paths. Pin each guide release
and verify its dependency graph using the frozen install above. Leave
`fhir_cache_compat` disabled to keep these installs local to the projects.

In Rust, open one manager per store. Resolve each resource and its
dependencies through the corresponding manager. Keep any resolution
cache scoped to that manager. Report the selected package name and
version from `ResolvedResource::package_info` alongside each result.
A missing dependency on one side should remain unresolved even if the
other project has a matching URL.

### Configuration Options

#### Registry Settings
- `url`: FHIR package registry URL (NPM package spec; default `https://packages.fhir.org`)
- `fallbacks`: Registries tried when the primary fails (default `["https://packages2.fhir.org/packages"]`)
- `[[registry.extra]]`: Additional non-NPM registries (for example `fs.get-ig.org`) with `client_type = "tarball-direct"` or `"s3-flat"`
- `timeout`: Network timeout in seconds
- `retry_attempts`: Number of retry attempts for failed requests

#### Storage Settings
- `cache_dir` holds downloaded data and the content-addressable store.
- `packages_dir` holds the installed package index in `storage.db`.
- `fhir_cache_compat` mirrors newly installed registry packages to `~/.fhir/packages` (default `false`).
- `max_cache_size`: Maximum cache size (e.g., "2GB", "500MB")

#### Optimization Settings
- `parallel_workers`: Number of workers for parallel package processing
- `batch_size`: Batch size for parallel operations
- `enable_checksums`: Enable package checksum validation for change detection
- `checksum_algorithm`: Algorithm to use (`blake3`, `sha256`, `sha1`)
- `checksum_cache_size`: Size of checksum cache
- `enable_metrics`: Enable performance metrics collection
- `metrics_interval`: Metrics collection interval

**Note**: SQLite handles indexing, compression, and memory mapping automatically - no manual configuration needed!

## API Overview

### Core Types

- **`CanonicalManager`**: Main entry point for all operations
- **`FcmConfig`**: Configuration management
- **`CanonicalResolver`**: Fast URL resolution engine
- **`SearchEngine`**: Advanced resource search capabilities
- **`SqliteStorage`**: SQLite-based storage with automatic indexing

### Key Methods

```rust
// Package management
manager.install_package("package-name", "version").await?;
manager.remove_package("package-name", "version").await?;
manager.list_packages().await?; // Vec<String> of "name@version"

// Batch installation (optimized for multiple packages)
manager.install_packages_batch(packages).await?; // Vec<PackageSpec>

// Resource resolution
let resource = manager.resolve("canonical-url").await?;
let resources = manager.batch_resolve(&urls).await?;

// Resolution with FHIR version
let resource = manager.resolve_with_fhir_version(
    "http://hl7.org/fhir/StructureDefinition/Patient",
    "4.0.1"
).await?;

// Search functionality
let results = manager.search()
    .await
    .resource_type("StructureDefinition")
    .package("hl7.fhir.us.core")
    .canonical_pattern("Patient")
    .execute()
    .await?;
for found in &results.resources {
    println!("{}", found.resource.id);
}

// Search parameter retrieval
let search_params = manager.get_search_parameters("Patient").await?;
for param in search_params {
    println!("{}: {} ({})", param.code, param.name, param.type_field);
}

// Load local packages
manager.load_from_directory(Path::new("/path/to/package"), Some("my.package@1.0.0")).await?;
manager.load_resources_from_directory(Path::new("/path/to/resources"), "my.namespace").await?;
```

### Resolve a batch of canonicals

On `main`, `manager.batch_resolve(&urls).await?` reuses the first successful
lookup for each identical input within the batch. Version pins are part of
the key. The returned resources remain independently owned and keep input
order, including duplicates. Failed lookups are omitted and a later duplicate
will retry. Search metrics count actual lookups. A new batch reads storage
again.

### Share parsed resources across repeated lookups

Version 0.2.16 includes the optional in-memory cache. Keep one cache
alive across reads of the same working set. The first lookup calls
`manager.resolve` and subsequent hits return an `Arc<ResolvedResource>`
without SQLite queries, file reads or JSON decoding.

```rust
use octofhir_canonical_manager::{CanonicalManager, Result};

async fn validate_batch(manager: &CanonicalManager, urls: &[String]) -> Result<()> {
    let cache = manager.resolution_cache(256);
    for url in urls {
        let hit = cache.resolve(url).await?;
        println!("{}", hit.resource.resource_type);
    }
    Ok(())
}
```

Each cache has its own least-recently-used limit in entries. Capacity zero
disables caching. Account for the size of parsed resources and any returned
handles your code retains. The key includes the entire URL and version pin.
Concurrent misses for a resident key share a single load. Failed loads are
retried on the next request.

Manager index invalidation retires old entries on the next read. After direct
storage writes or changes from another process, call
`manager.invalidate_indexes()` before reading again. Previously returned
handles keep their original data. Use the regular `manager.resolve` for
independently owned results or to read through storage on every call.

### Resolve a logical FHIR ID

When a reference gives you `StructureDefinition/Patient`, choose the package
that should supply the definition. The example assumes the R4 core package
is installed. Version 0.2.16 includes both `resolve_by_id` and the CLI command `resolve-id`.

```rust
use octofhir_canonical_manager::{CanonicalManager, ResourceScope, Result};

async fn patient_definition(manager: &CanonicalManager) -> Result<()> {
    let scope = ResourceScope::Package {
        name: "hl7.fhir.r4.core",
        version: "4.0.1",
    };
    let profile = manager.resolve_by_id("StructureDefinition", "Patient", scope).await?;
    println!("{}", profile.canonical_url);
    Ok(())
}
```

```bash
octofhir-fcm resolve-id StructureDefinition/Patient --package hl7.fhir.r4.core@4.0.1 --format json
octofhir-fcm resolve-id StructureDefinition/Patient --fhir-version 4.0.1
```

`ResourceScope::FhirVersion("4.0.1")` searches every package indexed for
that release. The lookup matches the type and logical ID case-sensitively
and checks the selected JSON before returning it. A missing ID yields
`ResourceIdNotFound`. Multiple matches yield `AmbiguousResourceId` even
when a package has higher priority. Narrow the scope to one package, or
use `resolve("url|version")` for a specific business version. For a list of
case-insensitive candidates across packages, use `find_by_type_and_id`.

## CLI Commands

| Command | Description |
|---------|-------------|
| `init` | Initialize FCM configuration |
| `install <package>@<version>` | Install a FHIR package and its dependencies |
| `install --all` | Install packages from the active configuration |
| `install --all --frozen-lockfile` | [Verify installed packages against the committed lockfile](#check-installed-packages-in-ci) |
| `remove <package>@<version>` | Remove FHIR package |
| `list` | List installed packages |
| `search <query>` | Search for resources |
| `search-params <resource-type>` | Get search parameters for a resource type |
| `resolve <url>` | Resolve canonical URL |
| `resolve-id <type>/<id>` | Resolve one logical ID with `--package name@version` or `--fhir-version release` |
| `update` | Update package indexes |
| `config` | Manage configuration |
| `store` | Inspect, verify, and clean the content-addressable store (`path`, `verify`, `gc`, `prune`) |
| `materialize` | Materialise installed packages into `<cwd>/.fcm/modules/` |
| `lock` | Write or refresh `fcm.lock` in the current directory |

## Performance

The canonical manager is optimized for speed and reliability:

### SQLite Backend Benefits
- **B-tree Indexes**: indexed canonical URL lookups without manual index management
- **WAL Mode**: Write-Ahead Logging for better concurrency and crash recovery
- **Single-Query Joins**: Eliminates separate package lookups for faster resolution
- **Atomic Transactions**: Ensures data consistency across operations
- **Automatic Optimization**: SQLite handles compression, memory mapping, and index maintenance

### Additional Optimizations
- **Batch Installation**: Install N packages with single index rebuild instead of N rebuilds
- **Streaming Downloads**: Efficient package downloads with progress tracking
- **Change Detection**: Blake3 checksums for fast package change detection
- **Parallel Processing**: Configurable worker threads for package extraction
- **Dependency Resolution**: Automatic handling of package dependencies
- **Smart Caching**: Minimizes network requests and disk I/O

### Benchmarks
The [US Core 7.0.0 benchmark](benches/us-core/README.md) measures local package
loading, the first 211 canonical lookups and repeated reads with different
cache sizes. See the [Linux and macOS lookup results](benches/us-core/reads.md)
for timings with the default manager and the opt-in resolution cache.

Run `cargo bench` for the [Criterion benchmarks](benches/) covering resolution,
search, installation, lockfiles, content storage and tar extraction.

## Architecture

### Storage Layer
- **SqliteStorage**: Industry-standard SQLite database with:
  - B-tree indexes for fast lookups
  - JSON storage for flexible resource data
  - WAL mode for concurrency
  - Atomic transactions for consistency

### Resolution Strategies
1. **Exact Match**: Direct B-tree index lookup (fastest)
2. **Version Fallback**: Find latest version of base URL
3. **Fuzzy Matching**: trigram index over canonical URLs for typo tolerance (`fuzzy-search` feature)

On `main`, `resolve("https://example.org/ValueSet/colors|1.2.0")` and
`resolve_with_version("https://example.org/ValueSet/colors", "1.2.0")`
both prefer an exact canonical with that business version. A resource
published at `https://example.org/ValueSet/colors/1.2.0` without a
`version` field can satisfy the same request. The original JSON remains
unchanged. This fallback requires an exact version-shaped path segment
and respects the requested FHIR release. A child named `draft` cannot
supply a missing version, but an explicit `"version": "draft"` can match.

### Search Capabilities
- Full-text search with inverted text index
- Filter by resource type, package, URL patterns
- Faceted search with relevance scoring
- SearchParameter resource queries

## Development

```bash
# Run tests
just test

# Check code quality
just check

# Fix formatting and linting
just fix-all

# Prepare for publishing
just prepare-publish

# Generate documentation
just docs

# Run examples
cargo run --example search_parameters
cargo run --example configuration
```

## Examples

See the [examples](examples/) directory for more usage examples:
- `basic_usage.rs`: Basic package management and resolution
- `package_management.rs`: Installing, listing and removing packages
- `advanced_search.rs`: Search queries and filters
- `search_parameters.rs`: Working with FHIR SearchParameters
- `configuration.rs`: Configuration management

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.

## Contributing

Contributions are welcome! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## Links

- [Documentation](https://docs.rs/octofhir-canonical-manager)
- [Crates.io](https://crates.io/crates/octofhir-canonical-manager)
- [Repository](https://github.com/octofhir/canonical-manager-rs)
- [Issue Tracker](https://github.com/octofhir/canonical-manager-rs/issues)

---

Made with ❤️ by OctoFHIR Team 🐙🦀

## Offline core

For local storage, package extraction, search and canonical URL resolution without
HTTP/TLS, use `octofhir-canonical-core` with default features disabled. See
[offline core usage and feature contracts](docs/offline-core.md). Existing
`octofhir-canonical-manager` imports and feature behavior remain compatible.
