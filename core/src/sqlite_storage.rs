//! SQLite-based storage for FHIR packages and resources
//!
//! Uses a deadpool-backed SQLite connection pool to provide async access
//! without blocking the Tokio runtime. All public APIs remain unchanged.

use crate::cas_storage::CasStorage;
use crate::config::StorageConfig;
use crate::content_hash::ContentHash;
use crate::domain::{PackageInfo, ResourceIndex, SD_FLAVORS};
use crate::error::{FcmError, Result, StorageError};
use crate::package::{ExtractedPackage, FhirResource};
use crate::store::{BlobHash, FileCas, StorePaths};
use chrono::{DateTime, Utc};
use deadpool_sqlite::rusqlite::{self, OptionalExtension};
use deadpool_sqlite::{Config as DeadpoolConfig, Pool, Runtime};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tracing::{debug, info, warn};

// Schema-version mismatch is an error, never a silent wipe: dropping the
// tables destroys cached packages that offline consumers cannot re-fetch.
// Rebuilding is opt-in via [`SqliteStorage::reset`] (`fcm store reset`);
// packages then re-download on next install. The lockfile (`fcm.lock`) is
// the only cross-version reproducibility contract.
//
// Tables `blobs`, `package_files`, `tarballs`, `package_provenance` are
// SQLite-only; they are not surfaced on the `PackageStore` /
// `SearchStorage` traits in `crate::traits`, which is a frozen interface
// used by external backends.
const SCHEMA_VERSION: i32 = 2;

pub struct SqliteStorage {
    pool: Pool,
    db_path: PathBuf,
    /// Tarball-level CAS shared with the registry client. Resource-level
    /// content lives in [`Self::file_cas`].
    #[allow(dead_code)]
    cas: Arc<CasStorage>,
    /// File-level CAS (SHA-256 hex, 2-char fanout) under
    /// `<cache_dir>/store/blobs/`. Holds canonicalised bytes for every
    /// resource; `resources.blob_hash` keys directly into it.
    file_cas: Arc<FileCas>,
}

/// Internal struct for building resource rows during insertion
#[derive(Debug, Clone)]
struct ResourceRow {
    resource_type: String,
    id: Option<String>,
    url: Option<String>,
    name: Option<String>,
    version: Option<String>,
    sd_kind: Option<String>,
    sd_derivation: Option<String>,
    sd_type: Option<String>,
    sd_base_definition: Option<String>,
    sd_abstract: Option<bool>,
    sd_impose_profiles: Option<Vec<String>>,
    sd_characteristics: Option<Vec<String>>,
    sd_flavor: Option<String>,
    content_hash: String,
    content_path: String,
    id_lower: Option<String>,
    name_lower: Option<String>,
    /// SHA-256 hex of canonical resource bytes — points into the
    /// file-level CAS at `<store>/blobs/<aa>/<bbcc...>`. `None` for
    /// rows whose bytes were never routed through the CAS.
    blob_hash: Option<String>,
    /// Relative file path inside the package tarball
    /// (e.g. `package/StructureDefinition-Patient.json`). Used to
    /// populate `package_files` for GC and the `~/.fhir/packages/` shim.
    package_relpath: Option<String>,
    /// Size of the canonical bytes (matches what FileCas stored).
    blob_size: u64,
}

impl SqliteStorage {
    /// SQL executed once per connection lifetime (via the deadpool
    /// `post_create` hook). Applies WAL journal mode, NORMAL synchronous,
    /// memory temp store, and foreign keys. Earlier code re-ran this on
    /// every `with_connection` call which forced 4 disk round-trips per
    /// query — visible as tail-latency under load.
    const CONNECTION_INIT_PRAGMAS: &'static str = r#"
        PRAGMA foreign_keys = ON;
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA temp_store = MEMORY;
    "#;

    async fn with_connection<F, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce(&mut rusqlite::Connection) -> rusqlite::Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let conn = self.pool.get().await.map_err(|e| {
            FcmError::Storage(StorageError::DatabaseError {
                message: format!("Failed to acquire SQLite connection: {e}"),
            })
        })?;

        let result = conn.interact(move |conn| f(conn)).await.map_err(|e| {
            FcmError::Storage(StorageError::DatabaseError {
                message: format!("SQLite connection worker failed: {e}"),
            })
        })?;

        result.map_err(|e| {
            FcmError::Storage(StorageError::DatabaseError {
                message: e.to_string(),
            })
        })
    }

    pub async fn new(config: StorageConfig) -> Result<Self> {
        Self::new_with_durability(config, true).await
    }

    /// Like [`Self::new`] but lets the caller opt out of `fsync` on
    /// every blob write. See [`crate::config::OptimizationConfig::durable_writes`]
    /// for the durability trade-off.
    ///
    /// Fails with [`StorageError::UnsupportedSchemaVersion`] when the
    /// on-disk schema version differs from [`SCHEMA_VERSION`]; existing
    /// data is left untouched. Use [`Self::reset`] to rebuild explicitly.
    pub async fn new_with_durability(config: StorageConfig, durable: bool) -> Result<Self> {
        let storage = Self::open(config, durable).await?;
        storage.init_schema().await?;
        info!(
            "SQLite storage initialized with connection pool at {:?}",
            storage.db_path
        );
        Ok(storage)
    }

    /// Explicitly drop and rebuild the storage schema (`fcm store reset`).
    ///
    /// This is the only path that discards cached packages on a schema
    /// change — opening storage normally never wipes data. Re-run install
    /// afterwards to repopulate.
    pub async fn reset(config: StorageConfig) -> Result<Self> {
        let storage = Self::open(config, true).await?;
        storage.drop_all_tables().await?;
        storage.create_schema().await?;
        storage.write_schema_version().await?;
        info!(
            "SQLite storage reset to schema version {} at {:?}",
            SCHEMA_VERSION, storage.db_path
        );
        Ok(storage)
    }

    /// Open the pool and CAS layers without touching the schema.
    async fn open(config: StorageConfig, durable: bool) -> Result<Self> {
        tokio::fs::create_dir_all(&config.packages_dir).await?;
        let db_path = config.packages_dir.join("storage.db");

        // Run init PRAGMAs once per connection lifetime via deadpool's
        // post_create hook. Pre-P1 the same PRAGMAs were re-applied on
        // every `with_connection` checkout — 4 extra disk round-trips per
        // query under contention.
        use deadpool_sqlite::{Hook, HookError};
        let post_create_hook = Hook::async_fn(|conn, _| {
            Box::pin(async move {
                conn.interact(|c| c.execute_batch(Self::CONNECTION_INIT_PRAGMAS))
                    .await
                    .map_err(|e| HookError::message(format!("post_create interact failed: {e}")))?
                    .map_err(HookError::Backend)?;
                Ok(())
            })
        });
        let pool = DeadpoolConfig::new(db_path.clone())
            .builder(Runtime::Tokio1)
            .map_err(|e| {
                FcmError::Storage(StorageError::InitializationFailed {
                    message: format!("Failed to create SQLite pool builder: {e}"),
                })
            })?
            .max_size(config.connection_pool_size)
            .wait_timeout(Some(std::time::Duration::from_secs(30)))
            .create_timeout(Some(std::time::Duration::from_secs(30)))
            .recycle_timeout(Some(std::time::Duration::from_secs(30)))
            .post_create(post_create_hook)
            .build()
            .map_err(|e| {
                FcmError::Storage(StorageError::InitializationFailed {
                    message: format!("Failed to create SQLite pool: {e}"),
                })
            })?;

        // CAS lives next to the packages directory. Prefer
        // `config.cache_dir` when explicitly set, falling back to
        // `<packages_dir>/../cache` for backwards compatibility. The
        // previous `unwrap_or(&config.packages_dir)` silently nested CAS
        // *inside* `packages_dir` when the latter sat at a filesystem
        // root, producing a subtly broken layout. Use `cache_dir` directly
        // — that field is always populated by config defaults.
        let cas_path = if !config.cache_dir.as_os_str().is_empty() {
            config.cache_dir.clone()
        } else if let Some(parent) = config.packages_dir.parent()
            && !parent.as_os_str().is_empty()
        {
            parent.join("cache")
        } else {
            return Err(FcmError::Storage(StorageError::InitializationFailed {
                message: format!(
                    "Cannot derive CAS path: packages_dir={} has no parent and cache_dir is empty",
                    config.packages_dir.display()
                ),
            }));
        };
        let cas = Arc::new(CasStorage::new(cas_path.clone()).await.map_err(|e| {
            FcmError::Storage(StorageError::IoError {
                message: format!("Failed to initialize CAS storage: {e}"),
            })
        })?);

        // File-level CAS sits under `<cache_dir>/store/` so it shares a
        // filesystem with the legacy CAS — keeps reflink/hardlink
        // viable when materialising into project-local layouts.
        let store_paths = StorePaths::with_root(cas_path.join("store"));
        store_paths.ensure_dirs().await.map_err(|e| {
            FcmError::Storage(StorageError::IoError {
                message: format!("Failed to materialise store layout: {e}"),
            })
        })?;
        let file_cas = Arc::new(FileCas::new_with_durability(store_paths, durable));

        Ok(Self {
            pool,
            db_path,
            cas,
            file_cas,
        })
    }

    async fn init_schema(&self) -> Result<()> {
        let current_version = self
            .with_connection(move |conn| {
                conn.execute_batch(
                    r#"
                    CREATE TABLE IF NOT EXISTS metadata (
                        key TEXT PRIMARY KEY,
                        value TEXT NOT NULL
                    );
                    "#,
                )?;

                let version = conn
                    .query_row(
                        "SELECT value FROM metadata WHERE key = 'schema_version'",
                        [],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?;

                Ok(version)
            })
            .await?
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);

        if current_version == 0 {
            // A fresh database has no tables yet. Tables without a version
            // marker are a pre-versioning legacy schema we cannot trust.
            let legacy = self
                .with_connection(|conn| {
                    conn.query_row(
                        "SELECT name FROM sqlite_master \
                         WHERE type = 'table' AND name = 'packages'",
                        [],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()
                })
                .await?
                .is_some();
            if legacy {
                return Err(Self::schema_mismatch_error(0));
            }
            self.create_schema().await?;
        } else if current_version != SCHEMA_VERSION {
            // Never wipe on open: offline consumers cannot re-fetch the
            // packages a silent drop would destroy. Rebuilding is opt-in
            // via `fcm store reset` ([`Self::reset`]).
            return Err(Self::schema_mismatch_error(current_version));
        }

        self.write_schema_version().await?;

        debug!("SQLite schema initialized (version {})", SCHEMA_VERSION);
        Ok(())
    }

    fn schema_mismatch_error(current: i32) -> FcmError {
        FcmError::Storage(StorageError::UnsupportedSchemaVersion {
            current,
            required: SCHEMA_VERSION,
            message: "Run 'fcm store reset' to rebuild the storage \
                      (cached packages are dropped and re-downloaded on next install)."
                .to_string(),
        })
    }

    async fn write_schema_version(&self) -> Result<()> {
        self.with_connection(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO metadata (key, value) VALUES (?1, ?2)",
                rusqlite::params!["schema_version", SCHEMA_VERSION.to_string()],
            )?;
            Ok(())
        })
        .await
    }

    async fn create_schema(&self) -> Result<()> {
        self.with_connection(move |conn| {
            conn.execute_batch(
                r#"
                -- Packages table (following fhir-package-loader pattern)
                CREATE TABLE IF NOT EXISTS packages (
                    rowid INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    version TEXT NOT NULL,
                    package_path TEXT,
                    fhir_version TEXT,
                    manifest_hash TEXT NOT NULL,
                    installed_at TEXT NOT NULL,
                    resource_count INTEGER NOT NULL,
                    priority INTEGER DEFAULT 0,
                    UNIQUE(name, version)
                );

                -- Resources table (following fhir-package-loader pattern with extensions)
                CREATE TABLE IF NOT EXISTS resources (
                    rowid INTEGER PRIMARY KEY,
                    -- Core fields
                    resource_type TEXT NOT NULL,
                    id TEXT,
                    url TEXT,
                    name TEXT,
                    version TEXT,
                    -- StructureDefinition specific fields (like fhir-package-loader)
                    sd_kind TEXT,
                    sd_derivation TEXT,
                    sd_type TEXT,
                    sd_base_definition TEXT,
                    sd_abstract INTEGER,
                    sd_impose_profiles TEXT,   -- JSON array as string
                    sd_characteristics TEXT,   -- JSON array as string
                    sd_flavor TEXT,            -- 'Extension', 'Profile', 'Type', 'Resource', 'Logical'
                    -- Package reference
                    package_name TEXT NOT NULL,
                    package_version TEXT NOT NULL,
                    fhir_version TEXT NOT NULL,
                    content_hash TEXT NOT NULL,
                    content_path TEXT NOT NULL,
                    -- SHA-256 hex of canonical bytes; nullable so rows
                    -- written before this column existed still resolve
                    -- via `content_path`.
                    blob_hash TEXT,
                    -- Lowercase variants for case-insensitive search (our extension)
                    id_lower TEXT,
                    name_lower TEXT,
                    FOREIGN KEY(package_name, package_version) REFERENCES packages(name, version) ON DELETE CASCADE
                );

                -- Indexes (following fhir-package-loader pattern)
                CREATE INDEX IF NOT EXISTS idx_package_name_version ON packages(name, version);
                CREATE INDEX IF NOT EXISTS idx_package_priority ON packages(priority);

                CREATE INDEX IF NOT EXISTS idx_resource_id_type_flavor ON resources(id_lower, resource_type, sd_flavor);
                CREATE INDEX IF NOT EXISTS idx_resource_name_type_flavor ON resources(name_lower, resource_type, sd_flavor);
                CREATE INDEX IF NOT EXISTS idx_resource_url_type_flavor ON resources(url, resource_type, sd_flavor);
                CREATE INDEX IF NOT EXISTS idx_resource_sd_flavor ON resources(sd_flavor) WHERE sd_flavor IS NOT NULL;
                CREATE INDEX IF NOT EXISTS idx_resource_package ON resources(package_name, package_version);
                CREATE INDEX IF NOT EXISTS idx_resource_fhir_version ON resources(fhir_version);
                CREATE INDEX IF NOT EXISTS idx_content_hash ON resources(content_hash);
                CREATE INDEX IF NOT EXISTS idx_resource_blob_hash ON resources(blob_hash) WHERE blob_hash IS NOT NULL;

                -- File-level CAS index. Each row pins a SHA-256 blob
                -- that lives at `<store>/blobs/<aa>/<bb...>`. Inserted
                -- lazily as packages are extracted; orphaned by
                -- `fcm store gc`.
                CREATE TABLE IF NOT EXISTS blobs (
                    hash TEXT PRIMARY KEY,           -- sha-256 hex
                    size INTEGER NOT NULL,
                    algo TEXT NOT NULL DEFAULT 'sha256',
                    inserted_at TEXT NOT NULL
                );

                -- Per-package file map: which blob each file inside a
                -- package resolves to. Identical files dedupe across
                -- versions and IGs because the blob hash is content-keyed.
                CREATE TABLE IF NOT EXISTS package_files (
                    package_id INTEGER NOT NULL,
                    file_path TEXT NOT NULL,
                    blob_hash TEXT NOT NULL,
                    file_kind TEXT,
                    PRIMARY KEY (package_id, file_path),
                    FOREIGN KEY (package_id) REFERENCES packages(rowid) ON DELETE CASCADE,
                    FOREIGN KEY (blob_hash) REFERENCES blobs(hash)
                );
                CREATE INDEX IF NOT EXISTS idx_package_files_blob ON package_files(blob_hash);

                -- Tarball CAS metadata. Both blake3 (for the legacy
                -- per-cache CAS path) and sha-512 SRI (lockfile-grade)
                -- are recorded so verification can run against either
                -- form regardless of which the registry advertised.
                CREATE TABLE IF NOT EXISTS tarballs (
                    hash TEXT PRIMARY KEY,          -- blake3 hex
                    size INTEGER NOT NULL,
                    package_name TEXT NOT NULL,
                    package_version TEXT NOT NULL,
                    sri_sha512 TEXT,                -- 'sha512-<base64>' lockfile-grade
                    sri_sha1 TEXT,                  -- 'sha1-<hex>' for legacy registries
                    downloaded_from TEXT,           -- registry URL
                    downloaded_at TEXT NOT NULL,
                    UNIQUE(package_name, package_version)
                );

                -- Provenance: which registry served each installed
                -- package, integrity claim, FHIR version, resolved
                -- dependency set. Drives lockfile emission and
                -- `store verify`.
                CREATE TABLE IF NOT EXISTS package_provenance (
                    package_id INTEGER PRIMARY KEY,
                    registry_url TEXT NOT NULL,
                    resolved_url TEXT NOT NULL,
                    -- SHA-512 SRI string `sha512-<base64>`. Computed locally
                    -- from tarball bytes during install (TOFU). Empty when
                    -- the install path didn't surface bytes (legacy paths).
                    integrity TEXT NOT NULL,
                    -- Registry-published SHA-1 (`sha1-<hex>`) when available.
                    -- Lets `fcm store verify` cross-check against what the
                    -- registry advertised vs what we observed.
                    sri_sha1 TEXT,
                    fhir_version TEXT,
                    -- JSON array of dependency strings `name@version`.
                    -- Sorted for determinism. Populated from the tarball's
                    -- `package.json#dependencies` at install time.
                    dependencies TEXT NOT NULL DEFAULT '[]',
                    recorded_at TEXT NOT NULL,
                    FOREIGN KEY (package_id) REFERENCES packages(rowid) ON DELETE CASCADE
                );
                "#,
            )?;
            Ok(())
        })
        .await?;

        debug!("Created database schema version {}", SCHEMA_VERSION);
        Ok(())
    }

    /// Drop every table (data + schema) so [`Self::create_schema`] can
    /// rebuild from scratch. Only used by the explicit [`Self::reset`].
    /// Indexes and views attached to the dropped tables are removed
    /// automatically by SQLite.
    async fn drop_all_tables(&self) -> Result<()> {
        self.with_connection(move |conn| {
            conn.execute_batch(
                r#"
                DROP TABLE IF EXISTS package_provenance;
                DROP TABLE IF EXISTS package_files;
                DROP TABLE IF EXISTS tarballs;
                DROP TABLE IF EXISTS blobs;
                DROP TABLE IF EXISTS resources;
                DROP TABLE IF EXISTS packages;
                "#,
            )?;
            // Reset version marker so init_schema treats the DB as fresh.
            conn.execute("DELETE FROM metadata WHERE key = 'schema_version'", [])?;
            Ok(())
        })
        .await?;
        Ok(())
    }

    /// Hand back the file-level CAS so callers (CLI `store` subcommands,
    /// the `~/.fhir/packages/` shim, GC walkers) can address blobs by
    /// hash without going through SQLite each time.
    pub fn file_cas(&self) -> &Arc<FileCas> {
        &self.file_cas
    }

    /// Hash resources, write their original bytes to CAS and assemble
    /// rows for `add_package` and `add_packages_batch`. Only read files
    /// that were omitted from the optional `raw` map.
    async fn build_resource_rows_with_raw(
        &self,
        resources: &[FhirResource],
        extraction_path: &Path,
        raw: &HashMap<PathBuf, Vec<u8>>,
    ) -> Result<Vec<ResourceRow>> {
        // Fan out per-resource work concurrently: read file bytes, hash,
        // insert into file CAS. Each resource is independent; FileCas
        // dedupes by content hash so concurrent writes of identical
        // bytes collapse to a single on-disk blob.
        use futures_util::stream::{self, StreamExt};
        use std::borrow::Cow;
        let concurrency = std::thread::available_parallelism()
            .map(|n| n.get().min(16))
            .unwrap_or(4);
        let file_cas = &self.file_cas;
        #[cfg(target_os = "macos")]
        let group = crate::store::cas::macos::WriteGroup::new(file_cas);
        #[cfg(target_os = "macos")]
        let writer = &group;

        // Borrow captured bytes for hashing. Disk reads, serialization and
        // blocking writes on macOS need owned buffers, bounded by concurrency.
        let rows = stream::iter(0..resources.len())
            .map(|index| async move {
                let resource = &resources[index];
                let content_bytes: Cow<'_, [u8]> = match raw.get(&resource.file_path) {
                    Some(bytes) => Cow::Borrowed(bytes),
                    None => Cow::Owned(match tokio::fs::read(&resource.file_path).await {
                        Ok(bytes) => bytes,
                        Err(_) => serde_json::to_vec(&resource.content).map_err(|e| {
                            FcmError::Storage(StorageError::IoError {
                                message: format!("Failed to serialize resource: {e}"),
                            })
                        })?,
                    }),
                };

                let content_hash = ContentHash::from_bytes(&content_bytes);
                let blob_size = content_bytes.len() as u64;
                #[cfg(target_os = "macos")]
                let blob_hash = writer.insert_bytes(content_bytes).await?;
                #[cfg(not(target_os = "macos"))]
                let blob_hash = file_cas.insert_bytes(&content_bytes).await?;

                let content_path = file_cas.path_for(&blob_hash).to_string_lossy().into_owned();

                let canonical_url = resource
                    .url
                    .clone()
                    .unwrap_or_else(|| format!("{}/{}", resource.resource_type, resource.id));

                let name = resource
                    .content
                    .get("name")
                    .and_then(|v| v.as_str())
                    .map(String::from);

                let sd_fields = extract_sd_fields(&resource.content);

                let package_relpath = resource
                    .file_path
                    .strip_prefix(extraction_path)
                    .ok()
                    .and_then(|p| p.to_str())
                    .map(String::from)
                    .or_else(|| {
                        resource
                            .file_path
                            .file_name()
                            .and_then(|n| n.to_str())
                            .map(String::from)
                    });

                Ok(ResourceRow {
                    resource_type: resource.resource_type.clone(),
                    id: Some(resource.id.clone()),
                    url: Some(canonical_url),
                    name_lower: name.as_ref().map(|n| n.to_lowercase()),
                    name,
                    version: resource.version.clone(),
                    sd_kind: sd_fields.sd_kind,
                    sd_derivation: sd_fields.sd_derivation,
                    sd_type: sd_fields.sd_type,
                    sd_base_definition: sd_fields.sd_base_definition,
                    sd_abstract: sd_fields.sd_abstract,
                    sd_impose_profiles: sd_fields.sd_impose_profiles,
                    sd_characteristics: sd_fields.sd_characteristics,
                    sd_flavor: sd_fields.sd_flavor,
                    content_hash: content_hash.to_hex(),
                    content_path,
                    id_lower: Some(resource.id.to_lowercase()),
                    blob_hash: Some(blob_hash.as_hex().to_string()),
                    package_relpath,
                    blob_size,
                })
            })
            .buffer_unordered(concurrency)
            // Let in-flight CAS writes finish even if another write failed.
            .collect::<Vec<Result<ResourceRow>>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        #[cfg(target_os = "macos")]
        group.finish().await?;
        Ok(rows)
    }

    /// Set package priority (higher = more preferred for resolution)
    pub async fn set_package_priority(
        &self,
        package_name: &str,
        package_version: &str,
        priority: i32,
    ) -> Result<()> {
        let name = package_name.to_string();
        let version = package_version.to_string();
        self.with_connection(move |conn| {
            conn.execute(
                "UPDATE packages SET priority = ?1 WHERE name = ?2 AND version = ?3",
                rusqlite::params![priority, name, version],
            )?;
            Ok(())
        })
        .await
    }

    /// Install a package once, preserving a prior install of the same name and version.
    pub async fn add_package(&self, package: ExtractedPackage) -> Result<()> {
        self.index_packages(vec![package]).await.map(|_| ())
    }

    /// Commit all new package indexes in one transaction. Existing package
    /// coordinates are immutable until explicitly removed. Repeated entries
    /// in the same batch use the first copy.
    #[tracing::instrument(name = "sqlite.add_packages_batch", skip_all, fields(count = packages.len()))]
    pub async fn add_packages_batch(&self, packages: Vec<ExtractedPackage>) -> Result<()> {
        info!("Adding {} packages in batch mode", packages.len());
        let start = std::time::Instant::now();

        let package_count = self.index_packages(packages).await?;
        let duration = start.elapsed();
        info!(
            "Batch indexing completed: {} packages in {:?}",
            package_count, duration
        );

        #[cfg(feature = "metrics")]
        {
            metrics::histogram!("batch_indexing_latency_ms")
                .record(duration.as_secs_f64() * 1000.0);
            metrics::counter!("batch_indexed_packages").increment(package_count as u64);
        }

        Ok(())
    }

    // Accept owned batches and borrowed individual packages without cloning
    // the resource trees or their original bytes.
    async fn index_packages<P: std::borrow::Borrow<ExtractedPackage>>(
        &self,
        packages: Vec<P>,
    ) -> Result<usize> {
        if packages.is_empty() {
            return Ok(0);
        }
        let keys: Vec<_> = packages
            .iter()
            .map(|input| {
                let package = input.borrow();
                (package.name.clone(), package.version.clone())
            })
            .collect();

        // Skip duplicate CAS work before touching files. The transaction also
        // checks the unique key in case another install wins the race.
        let include = self
            .with_connection(move |conn| {
                let mut seen = std::collections::HashSet::with_capacity(keys.len());
                let mut exists =
                    conn.prepare_cached("SELECT 1 FROM packages WHERE name = ?1 AND version = ?2")?;
                keys.into_iter()
                    .map(|key| {
                        let installed = exists.exists(rusqlite::params![&key.0, &key.1])?;
                        Ok(!installed && seen.insert(key))
                    })
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .await?;

        // Build batch data with new schema
        struct BatchPackage {
            name: String,
            version: String,
            fhir_version: String,
            manifest_hash: String,
            manifest_blob: String,
            manifest_size: u64,
            resource_count: usize,
            resources: Vec<ResourceRow>,
        }

        let mut batch_data: Vec<BatchPackage> = Vec::new();

        for (input, include) in packages.into_iter().zip(include) {
            if !include {
                continue;
            }
            let package = input.borrow();
            let fhir_version = package
                .manifest
                .fhir_versions
                .as_ref()
                .and_then(|versions| versions.first())
                .cloned()
                .unwrap_or_else(|| "4.0.1".to_string());

            let manifest_json = serde_json::to_string(&package.manifest).map_err(|e| {
                FcmError::Storage(StorageError::IoError {
                    message: format!("Failed to serialize manifest: {e}"),
                })
            })?;
            let manifest_hash = ContentHash::from_bytes(manifest_json.as_bytes());

            let resource_data = self
                .build_resource_rows_with_raw(
                    &package.resources,
                    &package.extraction_path,
                    &package.raw_bytes,
                )
                .await?;
            let (manifest_blob, manifest_size) = self.store_manifest(package).await?;

            batch_data.push(BatchPackage {
                name: package.name.clone(),
                version: package.version.clone(),
                fhir_version,
                manifest_hash: manifest_hash.to_hex(),
                manifest_blob,
                manifest_size,
                resource_count: resource_data.len(),
                resources: resource_data,
            });
        }

        if batch_data.is_empty() {
            return Ok(0);
        }
        self.with_connection(move |conn| {
            let tx = conn.transaction()?;
            let mut inserted = 0usize;

            let mut package_stmt = tx.prepare(
                "INSERT INTO packages (name, version, fhir_version, manifest_hash, installed_at, resource_count, priority)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(name, version) DO NOTHING",
            )?;

            let mut resource_stmt = tx.prepare(
                r#"INSERT OR REPLACE INTO resources (
                    resource_type, id, url, name, version,
                    sd_kind, sd_derivation, sd_type, sd_base_definition, sd_abstract,
                    sd_impose_profiles, sd_characteristics, sd_flavor,
                    package_name, package_version, fhir_version,
                    content_hash, content_path, blob_hash, id_lower, name_lower
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5,
                    ?6, ?7, ?8, ?9, ?10,
                    ?11, ?12, ?13,
                    ?14, ?15, ?16,
                    ?17, ?18, ?19, ?20, ?21
                )"#,
            )?;

            let now = Utc::now().to_rfc3339();

            for pkg in batch_data {
                let changes = package_stmt.execute(rusqlite::params![
                    &pkg.name,
                    &pkg.version,
                    &pkg.fhir_version,
                    &pkg.manifest_hash,
                    &now,
                    pkg.resource_count,
                    0,  // default priority
                ])?;
                if changes == 0 {
                    continue;
                }
                inserted += 1;
                let package_id = tx.last_insert_rowid();

                for r in pkg.resources {
                    let sd_impose_profiles_json = r.sd_impose_profiles
                        .as_ref()
                        .map(|v| serde_json::to_string(v).unwrap_or_default());
                    let sd_characteristics_json = r.sd_characteristics
                        .as_ref()
                        .map(|v| serde_json::to_string(v).unwrap_or_default());

                    resource_stmt.execute(rusqlite::params![
                        &r.resource_type,
                        &r.id,
                        &r.url,
                        &r.name,
                        &r.version,
                        &r.sd_kind,
                        &r.sd_derivation,
                        &r.sd_type,
                        &r.sd_base_definition,
                        r.sd_abstract.map(|b| if b { 1 } else { 0 }),
                        &sd_impose_profiles_json,
                        &sd_characteristics_json,
                        &r.sd_flavor,
                        &pkg.name,
                        &pkg.version,
                        &pkg.fhir_version,
                        &r.content_hash,
                        &r.content_path,
                        &r.blob_hash,
                        &r.id_lower,
                        &r.name_lower,
                    ])?;

                    if let (Some(blob), Some(relpath)) = (r.blob_hash.as_ref(), r.package_relpath.as_ref()) {
                        upsert_blob_and_file(&tx, package_id, blob, r.blob_size, relpath, "resource", &now)?;
                    }
                }
                upsert_blob_and_file(&tx, package_id, &pkg.manifest_blob, pkg.manifest_size, MANIFEST_PATH, "manifest", &now)?;
            }

            drop(resource_stmt);
            drop(package_stmt);
            tx.commit()?;
            Ok(inserted)
        })
        .await
    }

    /// Standard SELECT clause for resource queries (new schema)
    const RESOURCE_SELECT: &'static str = r#"
        SELECT r.url, r.resource_type, r.package_name, r.package_version, r.content_path, r.fhir_version,
               r.id, r.name, r.version,
               r.sd_kind, r.sd_derivation, r.sd_type, r.sd_base_definition, r.sd_abstract,
               r.sd_impose_profiles, r.sd_characteristics, r.sd_flavor,
               COALESCE(p.priority, 0) AS package_priority, r.blob_hash
        FROM resources r
        JOIN packages p ON r.package_name = p.name AND r.package_version = p.version
    "#;

    #[tracing::instrument(name = "sqlite.find_resource", skip(self), fields(key = %canonical_url))]
    pub async fn find_resource(&self, canonical_url: &str) -> Result<Option<ResourceIndex>> {
        self.exact_resource(canonical_url, None)
            .await
            .map(|hit| hit.map(|(index, _)| index))
    }

    pub async fn find_resource_with_fhir_version(
        &self,
        canonical_url: &str,
        fhir_version: &str,
    ) -> Result<Option<ResourceIndex>> {
        self.exact_resource(canonical_url, Some(fhir_version))
            .await
            .map(|hit| hit.map(|(index, _)| index))
    }

    /// Choose among packages containing the same canonical, filtering on
    /// the FHIR release before comparing priorities and business versions.
    async fn exact_resource(
        &self,
        canonical_url: &str,
        fhir_version: Option<&str>,
    ) -> Result<Option<(ResourceIndex, Option<String>)>> {
        let url = canonical_url.to_owned();
        let version = fhir_version.map(str::to_owned);
        self.with_connection(move |conn| {
            let query = format!(
                "{} WHERE r.url = ?1 AND (?2 IS NULL OR r.fhir_version = ?2)",
                Self::RESOURCE_SELECT
            );
            let mut stmt = conn.prepare_cached(&query)?;
            let mut rows = stmt.query(rusqlite::params![url, version])?;
            let mut best: Option<(ResourceIndex, Option<String>)> = None;
            let mut best_priority = i64::MIN;
            while let Some(row) = rows.next()? {
                let priority: i64 = row.get("package_priority")?;
                if priority < best_priority {
                    continue;
                }
                let candidate = extract_resource_index(row)?;
                if priority > best_priority
                    || best
                        .as_ref()
                        .is_none_or(|(prev, _)| candidate.compare_version(prev).is_gt())
                {
                    best = Some((candidate, row.get("blob_hash")?));
                    best_priority = priority;
                }
            }
            Ok(best)
        })
        .await
        .map_err(|err| match err {
            FcmError::Storage(StorageError::DatabaseError { message }) => {
                FcmError::Storage(StorageError::IoError {
                    message: format!("Failed to query resource: {message}"),
                })
            }
            other => other,
        })
    }

    #[tracing::instrument(name = "sqlite.find_by_base_url", skip(self), fields(base = %base_url))]
    pub async fn find_by_base_url(&self, base_url: &str) -> Result<Vec<ResourceIndex>> {
        // The URL index uses binary ordering. Seek to the first possible
        // match and stop at the first different prefix. This keeps path case,
        // escaped characters and Unicode literal, with no LIKE table scan.
        let prefix = base_url.to_owned();
        self.with_connection(move |conn| {
            let query = format!("{} WHERE r.url >= ?1 ORDER BY r.url", Self::RESOURCE_SELECT);
            let mut stmt = conn.prepare_cached(&query)?;
            let mut rows = stmt.query(rusqlite::params![prefix])?;
            let mut results = Vec::new();
            while let Some(row) = rows.next()? {
                if !matches!(row.get_ref(0)?, rusqlite::types::ValueRef::Text(url) if url.starts_with(prefix.as_bytes())) {
                    break;
                }
                results.push(extract_resource_index(row)?);
            }
            Ok(results)
        })
        .await
        .map_err(|err| match err {
            FcmError::Storage(StorageError::DatabaseError { message }) => {
                FcmError::Storage(StorageError::IoError {
                    message: format!("Failed to query resources: {message}"),
                })
            }
            other => other,
        })
    }

    /// Find a resource by its name field (case-insensitive).
    /// This enables SUSHI-compatible resolution where Parent: USCoreVitalSignsProfile
    /// can find a resource with name="USCoreVitalSignsProfile".
    pub async fn find_resource_by_name(&self, name: &str) -> Result<Option<ResourceIndex>> {
        let name_lower = name.to_lowercase();
        self.with_connection(move |conn| {
            let query = format!("{} WHERE r.name_lower = ?1 LIMIT 1", Self::RESOURCE_SELECT);
            conn.query_row(
                &query,
                rusqlite::params![name_lower],
                extract_resource_index,
            )
            .optional()
        })
        .await
        .map_err(|err| match err {
            FcmError::Storage(StorageError::DatabaseError { message }) => {
                FcmError::Storage(StorageError::IoError {
                    message: format!("Failed to query resource by name: {message}"),
                })
            }
            other => other,
        })
    }

    pub async fn find_latest_by_base_url(&self, base_url: &str) -> Result<Option<ResourceIndex>> {
        let base = base_url.to_owned();
        // A binary range ending at '0' covers exactly the '/' prefix in
        // the URL index. Avoid scanning every canonical on an exact miss.
        let stem = base_url.trim_end_matches('/');
        let lower = format!("{stem}/");
        let upper = format!("{stem}0");
        self.with_connection(move |conn| {
            let query = format!(
                "{} WHERE r.url = ?1 OR (r.url >= ?2 AND r.url < ?3)",
                Self::RESOURCE_SELECT
            );
            let mut stmt = conn.prepare(&query)?;
            let mut best: Option<ResourceIndex> = None;
            for row in stmt.query_map(
                rusqlite::params![base, lower, upper],
                extract_resource_index,
            )? {
                let item = row?;
                if item.matches_base(&base)
                    && best
                        .as_ref()
                        .is_none_or(|prev| item.compare_version(prev).is_gt())
                {
                    best = Some(item);
                }
            }
            Ok(best)
        })
        .await
    }

    #[tracing::instrument(name = "sqlite.get_resource", skip(self, resource_index), fields(canonical = %resource_index.canonical_url))]
    pub async fn get_resource(&self, resource_index: &ResourceIndex) -> Result<FhirResource> {
        let canonical_url = resource_index.canonical_url.clone();
        let package_name = resource_index.package_name.clone();
        let package_version = resource_index.package_version.clone();
        let fhir_version = resource_index.fhir_version.clone();

        // A package can contain multiple business versions of one canonical.
        // Match the selected index row's content path as well, otherwise the
        // returned JSON can belong to a different version than its metadata.
        let selected_path = resource_index.file_path.to_string_lossy().into_owned();
        // One DB hit pulls both addresses: `blob_hash` for the
        // file-level CAS, `content_path` as legacy fallback.
        let (blob_hex, content_path): (Option<String>, String) = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            self.with_connection(move |conn| {
                conn.query_row(
                    "SELECT blob_hash, content_path FROM resources
                     WHERE url = ?1 AND package_name = ?2 AND package_version = ?3
                       AND fhir_version = ?4 AND content_path = ?5",
                    rusqlite::params![
                        canonical_url,
                        package_name,
                        package_version,
                        fhir_version,
                        selected_path
                    ],
                    |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, String>(1)?)),
                )
            }),
        )
        .await
        .map_err(|_| {
            FcmError::Storage(StorageError::IoError {
                message: format!(
                    "Timeout getting resource address for {}",
                    resource_index.canonical_url
                ),
            })
        })?
        .map_err(|err| match err {
            FcmError::Storage(StorageError::DatabaseError { message }) => {
                FcmError::Storage(StorageError::IoError {
                    message: format!("Failed to get resource address: {message}"),
                })
            }
            other => other,
        })?;

        self.read_resource_content(resource_index, blob_hex, Path::new(&content_path))
            .await
    }

    async fn read_resource_content(
        &self,
        resource_index: &ResourceIndex,
        blob_hex: Option<String>,
        content_path: &Path,
    ) -> Result<FhirResource> {
        let bytes = match blob_hex {
            Some(hex) => {
                let blob = BlobHash::from_hex(hex);
                match self.file_cas.read(&blob).await {
                    Ok(b) => b,
                    Err(e) => {
                        // Blob row exists but the file vanished (manual
                        // GC, partial wipe, race with `store gc`). Fall
                        // back to the legacy CAS path so reads stay
                        // robust; let `store verify` surface the gap.
                        debug!(
                            "blob {} missing from FileCas, falling back to content_path: {e}",
                            blob.as_hex()
                        );
                        tokio::fs::read(content_path).await.map_err(|e| {
                            FcmError::Storage(StorageError::IoError {
                                message: format!(
                                    "Failed to read resource from CAS at {} (blob fallback): {}",
                                    content_path.display(),
                                    e
                                ),
                            })
                        })?
                    }
                }
            }
            None => tokio::fs::read(content_path).await.map_err(|e| {
                FcmError::Storage(StorageError::IoError {
                    message: format!(
                        "Failed to read resource from CAS at {}: {}",
                        content_path.display(),
                        e
                    ),
                })
            })?,
        };

        // Validate UTF-8 once for the whole document rather than for each
        // JSON string. Keep serde_json's original diagnostics on invalid input.
        let json_content = match std::str::from_utf8(&bytes) {
            Ok(text) => serde_json::from_str(text),
            Err(_) => serde_json::from_slice(&bytes),
        }
        .map_err(|e| {
            FcmError::Storage(StorageError::IoError {
                message: format!("Failed to parse resource JSON from CAS: {e}"),
            })
        })?;

        Ok(FhirResource {
            resource_type: resource_index.resource_type.clone(),
            id: resource_index.id.clone().unwrap_or_default(),
            url: Some(resource_index.canonical_url.clone()),
            version: resource_index.version.clone(),
            content: json_content,
            file_path: resource_index.file_path.clone(),
        })
    }

    /// Find resource by exact resource type and ID match (case-insensitive)
    /// This is much faster than text search for exact lookups
    pub async fn find_by_type_and_id(
        &self,
        resource_type: String,
        id: String,
    ) -> Result<Vec<ResourceIndex>> {
        let id_lower = id.to_lowercase();
        self.with_connection(move |conn| {
            let query = format!(
                "{} WHERE r.resource_type = ?1 AND r.id_lower = ?2",
                Self::RESOURCE_SELECT
            );
            let mut stmt = conn.prepare(&query)?;
            let resources = stmt
                .query_map(
                    rusqlite::params![resource_type, id_lower],
                    extract_resource_index,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(resources)
        })
        .await
    }

    /// Find resource by exact resource type and name match (case-insensitive)
    /// Useful for US Core profiles that have names like "USCoreMedicationRequestProfile"
    pub async fn find_by_type_and_name(
        &self,
        resource_type: String,
        name: String,
    ) -> Result<Vec<ResourceIndex>> {
        let name_lower = name.to_lowercase();
        self.with_connection(move |conn| {
            let query = format!(
                "{} WHERE r.resource_type = ?1 AND r.name_lower = ?2",
                Self::RESOURCE_SELECT
            );
            let mut stmt = conn.prepare(&query)?;
            let resources = stmt
                .query_map(
                    rusqlite::params![resource_type, name_lower],
                    extract_resource_index,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(resources)
        })
        .await
    }

    /// Find all resources by resource type and package name
    /// This queries the database directly without any caching
    pub async fn find_by_type_and_package(
        &self,
        resource_type: &str,
        package_name: &str,
    ) -> Result<Vec<ResourceIndex>> {
        let rt = resource_type.to_string();
        let pkg = package_name.to_string();
        self.with_connection(move |conn| {
            let query = format!(
                "{} WHERE r.resource_type = ?1 AND r.package_name = ?2",
                Self::RESOURCE_SELECT
            );
            let mut stmt = conn.prepare(&query)?;
            let resources = stmt
                .query_map(rusqlite::params![rt, pkg], extract_resource_index)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(resources)
        })
        .await
    }

    /// List all base FHIR resource type names (e.g., "Patient", "Observation")
    /// These are StructureDefinitions with sd_flavor = 'Resource'
    pub async fn list_base_resource_type_names(&self, fhir_version: &str) -> Result<Vec<String>> {
        let version = fhir_version.to_string();
        self.with_connection(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT DISTINCT name FROM resources
                 WHERE resource_type = 'StructureDefinition'
                   AND sd_flavor = 'Resource'
                   AND fhir_version = ?1
                   AND name IS NOT NULL",
            )?;
            let names = stmt
                .query_map(rusqlite::params![version], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            Ok(names)
        })
        .await
    }

    pub async fn list_packages(&self) -> Result<Vec<PackageInfo>> {
        self.with_connection(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT name, version, fhir_version, installed_at, resource_count FROM packages ORDER BY name, version",
            )?;

            let packages = stmt
                .query_map([], |row| {
                    Ok(PackageInfo {
                        name: row.get(0)?,
                        version: row.get(1)?,
                        fhir_version: row
                            .get::<_, Option<String>>(2)?
                            .unwrap_or_else(|| "4.0.1".to_string()),
                        installed_at: {
                            // A corrupted timestamp in the DB is a real
                            // data-integrity signal, not something to
                            // silently paper over with `Utc::now()`. Bubble
                            // it as a SQLite invalid-data error so the
                            // caller sees a typed StorageError.
                            let raw: String = row.get(3)?;
                            DateTime::parse_from_rfc3339(&raw)
                                .map(|dt| dt.with_timezone(&Utc))
                                .map_err(|e| {
                                    rusqlite::Error::FromSqlConversionFailure(
                                        3,
                                        rusqlite::types::Type::Text,
                                        Box::new(std::io::Error::other(format!(
                                            "Invalid RFC3339 timestamp '{raw}' in packages.installed_at: {e}"
                                        ))),
                                    )
                                })?
                        },
                        resource_count: row.get(4)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            Ok(packages)
        })
        .await
    }

    /// Point lookup: does the (name, version) pair exist in `packages`?
    ///
    /// O(1) on the primary key index. Use this instead of `list_packages()`
    /// when callers only need a presence check — a full table scan during
    /// recursive dependency installation otherwise becomes O(N×depth).
    pub async fn has_package(&self, name: &str, version: &str) -> Result<bool> {
        let pkg_name = name.to_string();
        let pkg_version = version.to_string();
        self.with_connection(move |conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT 1 FROM packages WHERE name = ?1 AND version = ?2 LIMIT 1",
            )?;
            let exists = stmt.exists([&pkg_name, &pkg_version])?;
            Ok(exists)
        })
        .await
    }

    /// Stores the package's `package.json` in the file CAS, as published when the extraction
    /// kept it, so the package folder can be laid out again from the store. Returns the blob
    /// hash and size.
    async fn store_manifest(&self, package: &ExtractedPackage) -> Result<(String, u64)> {
        let published = package.extraction_path.join(MANIFEST_PATH);
        let bytes = match tokio::fs::read(&published).await {
            Ok(bytes) => bytes,
            Err(_) => serde_json::to_vec_pretty(&package.manifest).map_err(|e| {
                FcmError::Storage(StorageError::IoError {
                    message: format!("Failed to serialize manifest: {e}"),
                })
            })?,
        };
        let blob = self.file_cas.insert_bytes(&bytes).await?;
        Ok((blob.as_hex().to_string(), bytes.len() as u64))
    }

    /// Read one manifest without enumerating or materialising all resource files.
    pub(crate) async fn package_manifest(
        &self,
        name: &str,
        version: &str,
    ) -> Result<crate::package::PackageManifest> {
        use crate::installed::drift;
        let id = format!("{name}@{version}");
        let (pkg, ver) = (name.to_owned(), version.to_owned());
        let hex: Option<String> = self
            .with_connection(move |conn| {
                conn.query_row(
                    "SELECT f.blob_hash FROM package_files f JOIN packages p ON f.package_id=p.rowid
                     WHERE p.name=?1 AND p.version=?2 AND f.file_path=?3",
                    rusqlite::params![pkg, ver, MANIFEST_PATH],
                    |row| row.get(0),
                ).optional()
            })
            .await?;
        let hash = BlobHash::from_hex(
            hex.ok_or_else(|| drift(format!("Missing stored manifest for {id}")))?,
        );
        let bytes = tokio::fs::read(self.file_cas.path_for(&hash))
            .await
            .map_err(|_| drift(format!("Cannot read stored manifest for {id}")))?;
        if BlobHash::from_bytes(&bytes) != hash {
            return Err(drift(format!(
                "Stored manifest integrity mismatch for {id}"
            )));
        }
        let manifest: crate::package::PackageManifest = serde_json::from_slice(&bytes)
            .map_err(|_| drift(format!("Invalid stored manifest for {id}")))?;
        if manifest.name != name || manifest.version != version {
            return Err(drift(format!("Stored manifest identity mismatch for {id}")));
        }
        Ok(manifest)
    }

    /// The files of an installed package as stored in the file CAS: each file's path inside
    /// the package folder (`package/Patient-example.json`) and the blob holding its bytes.
    /// `None` when the package is not installed.
    pub async fn package_files(
        &self,
        name: &str,
        version: &str,
    ) -> Result<Option<Vec<(String, PathBuf)>>> {
        let pkg_name = name.to_string();
        let pkg_version = version.to_string();
        let rows = self
            .with_connection(move |conn| {
                let package_id: Option<i64> = conn
                    .query_row(
                        "SELECT rowid FROM packages WHERE name = ?1 AND version = ?2",
                        rusqlite::params![pkg_name, pkg_version],
                        |row| row.get(0),
                    )
                    .optional()?;
                let Some(package_id) = package_id else {
                    return Ok(None);
                };
                let mut stmt = conn.prepare(
                    "SELECT file_path, blob_hash FROM package_files WHERE package_id = ?1",
                )?;
                let files = stmt
                    .query_map([package_id], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(Some(files))
            })
            .await?;
        Ok(rows.map(|files| {
            files
                .into_iter()
                .map(|(path, hex)| (path, self.file_cas.path_for(&BlobHash::from_hex(hex))))
                .collect()
        }))
    }

    pub async fn remove_package(&self, name: &str, version: &str) -> Result<bool> {
        let pkg_name = name.to_string();
        let pkg_version = version.to_string();
        self.with_connection(move |conn| {
            let tx = conn.transaction()?;

            tx.execute(
                "DELETE FROM resources WHERE package_name = ?1 AND package_version = ?2",
                rusqlite::params![pkg_name, pkg_version],
            )?;

            let deleted = tx.execute(
                "DELETE FROM packages WHERE name = ?1 AND version = ?2",
                rusqlite::params![pkg_name, pkg_version],
            )?;

            tx.commit()?;
            Ok(deleted > 0)
        })
        .await
    }

    pub async fn get_cache_entries(&self) -> Vec<ResourceIndex> {
        match self
            .with_connection(move |conn| {
                let query = Self::RESOURCE_SELECT;
                let mut stmt = conn.prepare(query)?;
                let rows = stmt
                    .query_map([], extract_resource_index)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
        {
            Ok(rows) => rows,
            Err(e) => {
                warn!("Failed to acquire snapshot of cache entries: {}", e);
                Vec::new()
            }
        }
    }

    /// The cache entries of the given resource types (all when empty), filtered in SQL.
    pub async fn get_cache_entries_of_types(
        &self,
        resource_types: &[String],
    ) -> Vec<ResourceIndex> {
        if resource_types.is_empty() {
            return self.get_cache_entries().await;
        }
        let types = resource_types.to_vec();
        match self
            .with_connection(move |conn| {
                let placeholders = vec!["?"; types.len()].join(", ");
                let query = format!(
                    "{} WHERE r.resource_type IN ({placeholders})",
                    Self::RESOURCE_SELECT
                );
                let mut stmt = conn.prepare(&query)?;
                let rows = stmt
                    .query_map(
                        rusqlite::params_from_iter(types.iter()),
                        extract_resource_index,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
        {
            Ok(rows) => rows,
            Err(e) => {
                warn!("Failed to read cache entries by type: {}", e);
                Vec::new()
            }
        }
    }

    /// Find resource by key (matches id, name, or url - case-insensitive for id/name)
    /// Following fhir-package-loader pattern for type filtering and priority ordering.
    ///
    /// # Arguments
    /// * `key` - The identifier to search for (matches id, name, or url)
    /// * `types` - Optional list of SD flavors or resource types to filter by
    /// * `exclude_extensions` - If true, excludes resources with sd_flavor = 'Extension'
    /// * `sort_by_priority` - If true, orders by package priority DESC then rowid DESC
    pub async fn find_resource_info(
        &self,
        key: &str,
        types: Option<&[&str]>,
        exclude_extensions: bool,
        sort_by_priority: bool,
    ) -> Result<Option<ResourceIndex>> {
        let key_lower = key.to_lowercase();
        let key_url = key.to_string();

        // Build type conditions
        let types_owned: Option<Vec<String>> =
            types.map(|t| t.iter().map(|s| s.to_string()).collect());

        self.with_connection(move |conn| {
            let mut conditions =
                vec!["(r.id_lower = ?1 OR r.name_lower = ?1 OR r.url = ?2)".to_string()];

            let mut params: Vec<Box<dyn rusqlite::ToSql>> =
                vec![Box::new(key_lower.clone()), Box::new(key_url.clone())];

            if let Some(ref types) = types_owned {
                let sd_flavors: Vec<&str> = types
                    .iter()
                    .filter(|t| SD_FLAVORS.contains(&t.as_str()))
                    .map(|s| s.as_str())
                    .collect();
                let resource_types: Vec<&str> = types
                    .iter()
                    .filter(|t| !SD_FLAVORS.contains(&t.as_str()))
                    .map(|s| s.as_str())
                    .collect();

                let mut type_conditions = Vec::new();

                if !sd_flavors.is_empty() {
                    let placeholders: Vec<String> = sd_flavors
                        .iter()
                        .enumerate()
                        .map(|(i, _)| format!("?{}", params.len() + i + 1))
                        .collect();
                    type_conditions.push(format!(
                        "(r.resource_type = 'StructureDefinition' AND r.sd_flavor IN ({}))",
                        placeholders.join(", ")
                    ));
                    for flavor in sd_flavors {
                        params.push(Box::new(flavor.to_string()));
                    }
                }

                if !resource_types.is_empty() {
                    let placeholders: Vec<String> = resource_types
                        .iter()
                        .enumerate()
                        .map(|(i, _)| format!("?{}", params.len() + i + 1))
                        .collect();
                    type_conditions
                        .push(format!("r.resource_type IN ({})", placeholders.join(", ")));
                    for rt in resource_types {
                        params.push(Box::new(rt.to_string()));
                    }
                }

                if !type_conditions.is_empty() {
                    conditions.push(format!("({})", type_conditions.join(" OR ")));
                }
            }

            if exclude_extensions {
                conditions.push("(r.sd_flavor IS NULL OR r.sd_flavor != 'Extension')".to_string());
            }

            let order = if sort_by_priority {
                "ORDER BY p.priority DESC, r.rowid DESC"
            } else {
                "ORDER BY r.rowid ASC"
            };

            let query = format!(
                "{} WHERE {} {} LIMIT 1",
                Self::RESOURCE_SELECT,
                conditions.join(" AND "),
                order
            );

            let param_refs: Vec<&dyn rusqlite::ToSql> = params.iter().map(|p| p.as_ref()).collect();

            conn.query_row(&query, param_refs.as_slice(), extract_resource_index)
                .optional()
        })
        .await
        .map_err(|err| match err {
            FcmError::Storage(StorageError::DatabaseError { message }) => {
                FcmError::Storage(StorageError::IoError {
                    message: format!("Failed to find resource info: {message}"),
                })
            }
            other => other,
        })
    }

    /// Find all matching resources by key with type filtering and priority ordering.
    /// Returns all matches instead of just the first one.
    pub async fn find_resource_infos(
        &self,
        key: &str,
        types: Option<&[&str]>,
        limit: Option<usize>,
    ) -> Result<Vec<ResourceIndex>> {
        let key_lower = key.to_lowercase();
        let key_url = key.to_string();
        let types_owned: Option<Vec<String>> =
            types.map(|t| t.iter().map(|s| s.to_string()).collect());

        self.with_connection(move |conn| {
            let mut conditions =
                vec!["(r.id_lower = ?1 OR r.name_lower = ?1 OR r.url = ?2)".to_string()];

            let mut params: Vec<Box<dyn rusqlite::ToSql>> =
                vec![Box::new(key_lower.clone()), Box::new(key_url.clone())];

            if let Some(ref types) = types_owned {
                let sd_flavors: Vec<&str> = types
                    .iter()
                    .filter(|t| SD_FLAVORS.contains(&t.as_str()))
                    .map(|s| s.as_str())
                    .collect();
                let resource_types: Vec<&str> = types
                    .iter()
                    .filter(|t| !SD_FLAVORS.contains(&t.as_str()))
                    .map(|s| s.as_str())
                    .collect();

                let mut type_conditions = Vec::new();

                if !sd_flavors.is_empty() {
                    let placeholders: Vec<String> = sd_flavors
                        .iter()
                        .enumerate()
                        .map(|(i, _)| format!("?{}", params.len() + i + 1))
                        .collect();
                    type_conditions.push(format!(
                        "(r.resource_type = 'StructureDefinition' AND r.sd_flavor IN ({}))",
                        placeholders.join(", ")
                    ));
                    for flavor in sd_flavors {
                        params.push(Box::new(flavor.to_string()));
                    }
                }

                if !resource_types.is_empty() {
                    let placeholders: Vec<String> = resource_types
                        .iter()
                        .enumerate()
                        .map(|(i, _)| format!("?{}", params.len() + i + 1))
                        .collect();
                    type_conditions
                        .push(format!("r.resource_type IN ({})", placeholders.join(", ")));
                    for rt in resource_types {
                        params.push(Box::new(rt.to_string()));
                    }
                }

                if !type_conditions.is_empty() {
                    conditions.push(format!("({})", type_conditions.join(" OR ")));
                }
            }

            let mut query = format!(
                "{} WHERE {} ORDER BY r.rowid ASC",
                Self::RESOURCE_SELECT,
                conditions.join(" AND ")
            );

            if let Some(lim) = limit {
                query.push_str(&format!(" LIMIT {}", lim));
            }

            let param_refs: Vec<&dyn rusqlite::ToSql> = params.iter().map(|p| p.as_ref()).collect();

            let mut stmt = conn.prepare(&query)?;
            let resources = stmt
                .query_map(param_refs.as_slice(), extract_resource_index)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(resources)
        })
        .await
        .map_err(|err| match err {
            FcmError::Storage(StorageError::DatabaseError { message }) => {
                FcmError::Storage(StorageError::IoError {
                    message: format!("Failed to find resource infos: {message}"),
                })
            }
            other => other,
        })
    }

    pub async fn compact(&self) -> Result<()> {
        self.with_connection(move |conn| {
            conn.execute_batch("VACUUM; ANALYZE;")?;
            Ok(())
        })
        .await?;
        info!("SQLite storage compacted");
        Ok(())
    }

    pub async fn get_stats(&self) -> Result<StorageStats> {
        let (package_count, resource_count) = self
            .with_connection(move |conn| {
                let package_count: i64 =
                    conn.query_row("SELECT COUNT(*) FROM packages", [], |row| row.get(0))?;

                let resource_count: i64 =
                    conn.query_row("SELECT COUNT(*) FROM resources", [], |row| row.get(0))?;

                Ok((package_count, resource_count))
            })
            .await?;

        let file_size = tokio::fs::metadata(&self.db_path)
            .await
            .map(|m| m.len())
            .unwrap_or(0);

        Ok(StorageStats {
            package_count: package_count as usize,
            resource_count: resource_count as usize,
            storage_size_bytes: file_size,
        })
    }

    /// Logical payload bytes indexed by the two content-addressable stores.
    /// Both tables use a content hash as their primary key, so shared files
    /// contribute once even when several packages reference them.
    pub(crate) async fn indexed_payload_bytes(&self) -> Result<u64> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT COALESCE((SELECT SUM(size) FROM blobs), 0)
                     + COALESCE((SELECT SUM(size) FROM tarballs), 0)",
                [],
                |row| row.get(0),
            )
        })
        .await
    }

    pub async fn integrity_check(&self) -> Result<IntegrityReport> {
        let integrity = self
            .with_connection(move |conn| {
                conn.query_row("PRAGMA integrity_check", [], |row| row.get(0))
            })
            .await?;

        let is_ok = integrity == "ok";

        Ok(IntegrityReport {
            is_valid: is_ok,
            errors: if is_ok { vec![] } else { vec![integrity] },
            warnings: vec![],
        })
    }

    /// Record the install provenance for a package.
    ///
    /// Called once per package after [`Self::add_package`] succeeds, with
    /// the integrity hash freshly computed from the downloaded tarball
    /// bytes (TOFU). Replaces any prior row for the same `(name, version)`
    /// — the latest install wins.
    ///
    /// **Backend boundary:** this method is on [`SqliteStorage`] directly,
    /// NOT on the [`crate::traits::PackageStore`] trait. The trait
    /// surface stays frozen for the downstream Postgres backend; only
    /// the bundled SQLite backend persists provenance metadata.
    /// Backends that don't track provenance simply produce lockfiles
    /// with empty integrity sentinels.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_install_provenance(
        &self,
        name: &str,
        version: &str,
        registry_url: &str,
        resolved_url: &str,
        integrity: &str,
        sri_sha1: Option<&str>,
        fhir_version: Option<&str>,
        dependencies: &[String],
    ) -> Result<()> {
        // Sort + dedup deps for byte-deterministic output.
        let mut deps_sorted: Vec<String> = dependencies.to_vec();
        deps_sorted.sort();
        deps_sorted.dedup();
        let deps_json = serde_json::to_string(&deps_sorted).map_err(|e| {
            FcmError::Storage(StorageError::DatabaseError {
                message: format!("Failed to encode deps JSON: {e}"),
            })
        })?;
        let registry_url = registry_url.to_string();
        let resolved_url = resolved_url.to_string();
        let integrity = integrity.to_string();
        let sri_sha1 = sri_sha1.map(String::from);
        let fhir_version = fhir_version.map(String::from);
        let name = name.to_string();
        let version = version.to_string();
        let recorded_at = Utc::now().to_rfc3339();

        self.with_connection(move |conn| {
            // Look up package_id from packages table.
            let package_id: Option<i64> = conn
                .query_row(
                    "SELECT rowid FROM packages WHERE name = ?1 AND version = ?2",
                    rusqlite::params![&name, &version],
                    |row| row.get::<_, i64>(0),
                )
                .optional()?;
            let Some(package_id) = package_id else {
                // Caller bug: provenance recorded for a package that
                // wasn't installed. Surface as DB-shape error so it
                // shows up in tests.
                return Err(rusqlite::Error::QueryReturnedNoRows);
            };

            conn.execute(
                r#"
                INSERT INTO package_provenance
                    (package_id, registry_url, resolved_url, integrity,
                     sri_sha1, fhir_version, dependencies, recorded_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                ON CONFLICT(package_id) DO UPDATE SET
                    registry_url = excluded.registry_url,
                    resolved_url = excluded.resolved_url,
                    integrity    = excluded.integrity,
                    sri_sha1     = excluded.sri_sha1,
                    fhir_version = excluded.fhir_version,
                    dependencies = excluded.dependencies,
                    recorded_at  = excluded.recorded_at
                "#,
                rusqlite::params![
                    package_id,
                    registry_url,
                    resolved_url,
                    integrity,
                    sri_sha1,
                    fhir_version,
                    deps_json,
                    recorded_at,
                ],
            )?;
            Ok(())
        })
        .await
    }

    /// Fetch the install provenance for a single package, if recorded.
    ///
    /// Returns `Ok(None)` when the package exists but provenance was
    /// never recorded (legacy installs predating P2). Used by the
    /// lockfile generator to populate `resolved`/`integrity`/`dependencies`
    /// fields with real data instead of placeholders.
    pub async fn get_install_provenance(
        &self,
        name: &str,
        version: &str,
    ) -> Result<Option<InstallProvenance>> {
        let name = name.to_string();
        let version = version.to_string();
        type ProvenanceRow = (
            String,
            String,
            String,
            Option<String>,
            Option<String>,
            String,
        );
        self.with_connection(move |conn| {
            let row: Option<ProvenanceRow> = conn
                .query_row(
                    r#"
                    SELECT pp.registry_url, pp.resolved_url, pp.integrity,
                           pp.sri_sha1, pp.fhir_version, pp.dependencies
                    FROM package_provenance pp
                    JOIN packages p ON p.rowid = pp.package_id
                    WHERE p.name = ?1 AND p.version = ?2
                    "#,
                    rusqlite::params![&name, &version],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, Option<String>>(3)?,
                            row.get::<_, Option<String>>(4)?,
                            row.get::<_, String>(5)?,
                        ))
                    },
                )
                .optional()?;
            Ok(row)
        })
        .await
        .map(|opt| {
            opt.map(|(reg, resolved, integ, sha1, fv, deps_json)| {
                let dependencies: Vec<String> =
                    serde_json::from_str(&deps_json).unwrap_or_default();
                InstallProvenance {
                    registry_url: reg,
                    resolved_url: resolved,
                    integrity: integ,
                    sri_sha1: sha1,
                    fhir_version: fv,
                    dependencies,
                }
            })
        })
    }

    /// Record a downloaded tarball's identity.
    ///
    /// `blake3_hex` matches the key [`crate::cas_storage::CasStorage`]
    /// uses on disk so verification can locate the bytes. `sri_sha512`
    /// is the lockfile integrity claim; `sri_sha1` is whatever the
    /// registry advertised. Idempotent on `(name, version)`.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_tarball(
        &self,
        name: &str,
        version: &str,
        blake3_hex: &str,
        size: u64,
        sri_sha512: Option<&str>,
        sri_sha1: Option<&str>,
        downloaded_from: Option<&str>,
    ) -> Result<()> {
        let name = name.to_string();
        let version = version.to_string();
        let blake3_hex = blake3_hex.to_string();
        let sri_sha512 = sri_sha512.map(String::from);
        let sri_sha1 = sri_sha1.map(String::from);
        let downloaded_from = downloaded_from.map(String::from);
        let now = Utc::now().to_rfc3339();
        self.with_connection(move |conn| {
            conn.execute(
                r#"
                INSERT INTO tarballs (hash, size, package_name, package_version,
                                      sri_sha512, sri_sha1, downloaded_from, downloaded_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                ON CONFLICT(package_name, package_version) DO UPDATE SET
                    hash            = excluded.hash,
                    size            = excluded.size,
                    sri_sha512      = excluded.sri_sha512,
                    sri_sha1        = excluded.sri_sha1,
                    downloaded_from = excluded.downloaded_from,
                    downloaded_at   = excluded.downloaded_at
                "#,
                rusqlite::params![
                    blake3_hex,
                    size as i64,
                    name,
                    version,
                    sri_sha512,
                    sri_sha1,
                    downloaded_from,
                    now,
                ],
            )?;
            Ok(())
        })
        .await
    }

    /// Fetch a previously-recorded tarball metadata row.
    pub async fn get_tarball(&self, name: &str, version: &str) -> Result<Option<TarballRecord>> {
        let name = name.to_string();
        let version = version.to_string();
        self.with_connection(move |conn| {
            conn.query_row(
                r#"SELECT hash, size, sri_sha512, sri_sha1, downloaded_from, downloaded_at
                   FROM tarballs WHERE package_name = ?1 AND package_version = ?2"#,
                rusqlite::params![name, version],
                |row| {
                    Ok(TarballRecord {
                        blake3_hex: row.get(0)?,
                        size: row.get::<_, i64>(1)? as u64,
                        sri_sha512: row.get(2)?,
                        sri_sha1: row.get(3)?,
                        downloaded_from: row.get(4)?,
                        downloaded_at: row.get(5)?,
                    })
                },
            )
            .optional()
        })
        .await
    }

    /// List blobs that no `package_files` row references. Used by
    /// `fcm store gc`. Returns `(hash, size)` pairs; caller decides
    /// whether to actually delete (so dry-run flows can preview).
    pub async fn list_orphan_blobs(&self) -> Result<Vec<(String, u64)>> {
        self.with_connection(move |conn| {
            let mut stmt = conn.prepare(
                r#"SELECT b.hash, b.size FROM blobs b
                   LEFT JOIN package_files pf ON pf.blob_hash = b.hash
                   WHERE pf.blob_hash IS NULL"#,
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u64))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    /// List tarballs whose `(package_name, package_version)` no longer
    /// matches an installed package. Used by `fcm store gc`.
    pub async fn list_orphan_tarballs(&self) -> Result<Vec<TarballRecord>> {
        self.with_connection(move |conn| {
            let mut stmt = conn.prepare(
                r#"SELECT t.hash, t.size, t.sri_sha512, t.sri_sha1,
                          t.downloaded_from, t.downloaded_at,
                          t.package_name, t.package_version
                   FROM tarballs t
                   LEFT JOIN packages p
                     ON p.name = t.package_name AND p.version = t.package_version
                   WHERE p.rowid IS NULL"#,
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        TarballRecord {
                            blake3_hex: row.get(0)?,
                            size: row.get::<_, i64>(1)? as u64,
                            sri_sha512: row.get(2)?,
                            sri_sha1: row.get(3)?,
                            downloaded_from: row.get(4)?,
                            downloaded_at: row.get(5)?,
                        },
                        row.get::<_, String>(6)?,
                        row.get::<_, String>(7)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .into_iter()
                .map(|(rec, _, _)| rec)
                .collect();
            Ok(rows)
        })
        .await
    }

    /// Delete blob metadata rows whose hash is in `hashes`. Caller is
    /// responsible for removing the on-disk files via [`FileCas`] —
    /// kept separate so dry-run callers can preview without mutating
    /// disk state.
    pub async fn delete_blob_rows(&self, hashes: Vec<String>) -> Result<usize> {
        if hashes.is_empty() {
            return Ok(0);
        }
        self.with_connection(move |conn| {
            let tx = conn.transaction()?;
            let mut count = 0usize;
            {
                let mut stmt = tx.prepare("DELETE FROM blobs WHERE hash = ?1")?;
                for h in &hashes {
                    count += stmt.execute(rusqlite::params![h])?;
                }
            }
            tx.commit()?;
            Ok(count)
        })
        .await
    }

    /// Delete tarball metadata rows for the given hashes.
    pub async fn delete_tarball_rows(&self, hashes: Vec<String>) -> Result<usize> {
        if hashes.is_empty() {
            return Ok(0);
        }
        self.with_connection(move |conn| {
            let tx = conn.transaction()?;
            let mut count = 0usize;
            {
                let mut stmt = tx.prepare("DELETE FROM tarballs WHERE hash = ?1")?;
                for h in &hashes {
                    count += stmt.execute(rusqlite::params![h])?;
                }
            }
            tx.commit()?;
            Ok(count)
        })
        .await
    }

    /// Walk every blob row and re-hash the on-disk file, comparing
    /// against the recorded hash. Returns the list of mismatches.
    /// Empty list means the file CAS is consistent with the index.
    pub async fn verify_blobs(&self) -> Result<Vec<BlobMismatch>> {
        // Pull (hash, size) from SQLite, then verify on disk outside the
        // SQL connection so we don't tie up the pool while hashing.
        let rows: Vec<(String, u64)> = self
            .with_connection(move |conn| {
                let mut stmt = conn.prepare("SELECT hash, size FROM blobs")?;
                let rs = stmt
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u64))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rs)
            })
            .await?;

        let mut mismatches = Vec::new();
        for (hex, expected_size) in rows {
            let blob = BlobHash::from_hex(hex.clone());
            match self.file_cas.read(&blob).await {
                Ok(bytes) => {
                    if bytes.len() as u64 != expected_size {
                        mismatches.push(BlobMismatch {
                            hash: hex,
                            kind: BlobMismatchKind::SizeMismatch {
                                want: expected_size,
                                got: bytes.len() as u64,
                            },
                        });
                        continue;
                    }
                    let actual = BlobHash::from_bytes(&bytes);
                    if actual.as_hex() != blob.as_hex() {
                        mismatches.push(BlobMismatch {
                            hash: blob.as_hex().to_string(),
                            kind: BlobMismatchKind::HashMismatch {
                                got: actual.as_hex().to_string(),
                            },
                        });
                    }
                }
                Err(e) => mismatches.push(BlobMismatch {
                    hash: hex,
                    kind: BlobMismatchKind::Missing(e.to_string()),
                }),
            }
        }
        Ok(mismatches)
    }
}

/// Where a package keeps its manifest, relative to the package folder.
const MANIFEST_PATH: &str = "package/package.json";

/// Inserts (or refreshes) a `blobs` row plus the matching
/// `package_files` row inside an open transaction. Uses
/// `INSERT OR IGNORE` for `blobs` so identical-content inserts dedupe;
/// `INSERT OR REPLACE` for `package_files` so re-installs of the same
/// path under a refreshed package_id don't double-insert.
fn upsert_blob_and_file(
    tx: &rusqlite::Transaction<'_>,
    package_id: i64,
    blob_hash: &str,
    blob_size: u64,
    file_path: &str,
    file_kind: &str,
    now_rfc3339: &str,
) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "INSERT OR IGNORE INTO blobs (hash, size, algo, inserted_at) VALUES (?1, ?2, 'sha256', ?3)",
    )?
    .execute(rusqlite::params![blob_hash, blob_size as i64, now_rfc3339])?;
    tx.prepare_cached(
        r#"INSERT INTO package_files (package_id, file_path, blob_hash, file_kind)
           VALUES (?1, ?2, ?3, ?4)
           ON CONFLICT(package_id, file_path) DO UPDATE SET
               blob_hash = excluded.blob_hash,
               file_kind = excluded.file_kind"#,
    )?
    .execute(rusqlite::params![
        package_id, file_path, blob_hash, file_kind
    ])?;
    Ok(())
}

/// One row of `tarballs`: identity + integrity claims for an installed
/// package's tarball bytes. Returned by [`SqliteStorage::get_tarball`].
#[derive(Debug, Clone)]
pub struct TarballRecord {
    /// Blake3 hex of the raw tarball — primary key, also the legacy
    /// CAS path under `<cache>/cas/packages/<hex>.tgz`.
    pub blake3_hex: String,
    pub size: u64,
    /// SHA-512 SRI string (`sha512-<base64>`) computed at install time.
    /// Same value mirrored in `package_provenance.integrity` and the
    /// lockfile's `integrity` field.
    pub sri_sha512: Option<String>,
    /// Whatever SHA-1 the registry advertised, kept verbatim.
    pub sri_sha1: Option<String>,
    /// Registry URL the bytes came from on first install.
    pub downloaded_from: Option<String>,
    /// RFC3339 timestamp.
    pub downloaded_at: String,
}

/// Per-blob verification finding. Empty list returned by
/// [`SqliteStorage::verify_blobs`] means the file CAS is consistent.
#[derive(Debug, Clone)]
pub struct BlobMismatch {
    pub hash: String,
    pub kind: BlobMismatchKind,
}

#[derive(Debug, Clone)]
pub enum BlobMismatchKind {
    /// The on-disk blob hashes to a different value than the row name.
    HashMismatch { got: String },
    /// The file size disagrees with what we recorded.
    SizeMismatch { want: u64, got: u64 },
    /// The on-disk file is gone entirely.
    Missing(String),
}

/// Per-package provenance record. Returned by
/// [`SqliteStorage::get_install_provenance`].
#[derive(Debug, Clone)]
pub struct InstallProvenance {
    pub registry_url: String,
    pub resolved_url: String,
    /// SHA-512 SRI string `sha512-<base64>`, locally computed at install
    /// time. Empty when bytes weren't surfaced through the install path.
    pub integrity: String,
    /// Registry-published SHA-1 (`sha1-<hex>`) when the registry
    /// advertised one alongside the tarball.
    pub sri_sha1: Option<String>,
    pub fhir_version: Option<String>,
    /// Sorted, deduped list of `name@version` dependency strings.
    pub dependencies: Vec<String>,
}

/// Extracted StructureDefinition-specific fields (following fhir-package-loader)
#[derive(Debug, Clone, Default)]
pub struct SdFields {
    pub sd_kind: Option<String>,
    pub sd_derivation: Option<String>,
    pub sd_type: Option<String>,
    pub sd_base_definition: Option<String>,
    pub sd_abstract: Option<bool>,
    pub sd_impose_profiles: Option<Vec<String>>,
    pub sd_characteristics: Option<Vec<String>>,
    pub sd_flavor: Option<String>,
}

/// Compute SD flavor from FHIR resource JSON (same logic as fhir-package-loader)
pub fn compute_sd_flavor(content: &serde_json::Value) -> Option<&'static str> {
    if content.get("resourceType")?.as_str()? != "StructureDefinition" {
        return None;
    }

    let type_val = content.get("type").and_then(|v| v.as_str());
    let kind = content.get("kind").and_then(|v| v.as_str());
    let derivation = content.get("derivation").and_then(|v| v.as_str());
    let base_def = content.get("baseDefinition").and_then(|v| v.as_str());

    // Extension: type='Extension' and not base Element (same as fhir-package-loader)
    if type_val == Some("Extension")
        && base_def != Some("http://hl7.org/fhir/StructureDefinition/Element")
    {
        return Some("Extension");
    }

    // Profile: derivation='constraint'
    if derivation == Some("constraint") {
        return Some("Profile");
    }

    // Type: kind contains 'type' (primitive-type, complex-type, datatype)
    if let Some(k) = kind
        && k.contains("type")
    {
        return Some("Type");
    }

    // Resource: kind='resource'
    if kind == Some("resource") {
        return Some("Resource");
    }

    // Logical: kind='logical'
    if kind == Some("logical") {
        return Some("Logical");
    }

    None
}

/// Extract all SD-specific fields from FHIR resource JSON
pub fn extract_sd_fields(content: &serde_json::Value) -> SdFields {
    if content.get("resourceType").and_then(|v| v.as_str()) != Some("StructureDefinition") {
        return SdFields::default();
    }

    let sd_kind = content
        .get("kind")
        .and_then(|v| v.as_str())
        .map(String::from);
    let sd_derivation = content
        .get("derivation")
        .and_then(|v| v.as_str())
        .map(String::from);
    let sd_type = content
        .get("type")
        .and_then(|v| v.as_str())
        .map(String::from);
    let sd_base_definition = content
        .get("baseDefinition")
        .and_then(|v| v.as_str())
        .map(String::from);
    let sd_abstract = content.get("abstract").and_then(|v| v.as_bool());

    // Extract imposeProfile extension (like fhir-package-loader)
    let sd_impose_profiles = content
        .get("extension")
        .and_then(|v| v.as_array())
        .map(|exts| {
            exts.iter()
                .filter(|ext| {
                    ext.get("url").and_then(|u| u.as_str())
                        == Some("http://hl7.org/fhir/StructureDefinition/structuredefinition-imposeProfile")
                })
                .filter_map(|ext| {
                    ext.get("valueCanonical")
                        .and_then(|v| v.as_str())
                        .map(String::from)
                })
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty());

    // Extract type-characteristics extension (like fhir-package-loader)
    let sd_characteristics = content
        .get("extension")
        .and_then(|v| v.as_array())
        .map(|exts| {
            exts.iter()
                .filter(|ext| {
                    ext.get("url").and_then(|u| u.as_str())
                        == Some("http://hl7.org/fhir/StructureDefinition/structuredefinition-type-characteristics")
                })
                .filter_map(|ext| {
                    ext.get("valueCode")
                        .and_then(|v| v.as_str())
                        .map(String::from)
                })
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty());

    let sd_flavor = compute_sd_flavor(content).map(String::from);

    SdFields {
        sd_kind,
        sd_derivation,
        sd_type,
        sd_base_definition,
        sd_abstract,
        sd_impose_profiles,
        sd_characteristics,
        sd_flavor,
    }
}

fn extract_resource_index(row: &rusqlite::Row<'_>) -> rusqlite::Result<ResourceIndex> {
    // New schema: columns are in order of the SELECT statement
    // url, resource_type, package_name, package_version, content_path, fhir_version,
    // id, name, version, sd_kind, sd_derivation, sd_type, sd_base_definition, sd_abstract,
    // sd_impose_profiles, sd_characteristics, sd_flavor
    let sd_impose_profiles_json: Option<String> = row.get(14)?;
    let sd_characteristics_json: Option<String> = row.get(15)?;

    Ok(ResourceIndex {
        canonical_url: row.get(0)?,
        resource_type: row.get(1)?,
        package_name: row.get(2)?,
        package_version: row.get(3)?,
        file_path: PathBuf::from(row.get::<_, String>(4)?),
        fhir_version: row.get(5)?,
        id: row.get(6)?,
        name: row.get(7)?,
        version: row.get(8)?,
        sd_kind: row.get(9)?,
        sd_derivation: row.get(10)?,
        sd_type: row.get(11)?,
        sd_base_definition: row.get(12)?,
        sd_abstract: row.get::<_, Option<i32>>(13)?.map(|v| v != 0),
        sd_impose_profiles: sd_impose_profiles_json.and_then(|s| serde_json::from_str(&s).ok()),
        sd_characteristics: sd_characteristics_json.and_then(|s| serde_json::from_str(&s).ok()),
        sd_flavor: row.get(16)?,
    })
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StorageStats {
    pub package_count: usize,
    pub resource_count: usize,
    pub storage_size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntegrityReport {
    pub is_valid: bool,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

// Implement SearchStorage trait for SqliteStorage
#[async_trait::async_trait]
impl crate::traits::SearchStorage for SqliteStorage {
    async fn find_resource(&self, canonical_url: &str) -> Result<Option<ResourceIndex>> {
        SqliteStorage::find_resource(self, canonical_url).await
    }

    async fn find_resource_with_fhir_version(
        &self,
        canonical_url: &str,
        fhir_version: &str,
    ) -> Result<Option<ResourceIndex>> {
        SqliteStorage::find_resource_with_fhir_version(self, canonical_url, fhir_version).await
    }

    async fn find_resource_with_content(
        &self,
        canonical_url: &str,
        fhir_version: Option<&str>,
    ) -> Result<Option<(ResourceIndex, FhirResource)>> {
        let Some((index, blob)) = self.exact_resource(canonical_url, fhir_version).await? else {
            return Ok(None);
        };
        // The statement and pool connection have been released before file I/O.
        let resource = self
            .read_resource_content(&index, blob, &index.file_path)
            .await?;
        Ok(Some((index, resource)))
    }

    async fn find_by_base_url(&self, base_url: &str) -> Result<Vec<ResourceIndex>> {
        SqliteStorage::find_by_base_url(self, base_url).await
    }

    async fn find_latest_by_base_url(&self, base_url: &str) -> Result<Option<ResourceIndex>> {
        SqliteStorage::find_latest_by_base_url(self, base_url).await
    }

    async fn find_resource_by_name(&self, name: &str) -> Result<Option<ResourceIndex>> {
        SqliteStorage::find_resource_by_name(self, name).await
    }

    async fn find_by_type_and_id(
        &self,
        resource_type: String,
        id: String,
    ) -> Result<Vec<ResourceIndex>> {
        SqliteStorage::find_by_type_and_id(self, resource_type, id).await
    }

    async fn find_by_type_and_name(
        &self,
        resource_type: String,
        name: String,
    ) -> Result<Vec<ResourceIndex>> {
        SqliteStorage::find_by_type_and_name(self, resource_type, name).await
    }

    async fn find_resource_info(
        &self,
        key: &str,
        types: Option<&[&str]>,
        exclude_extensions: bool,
        sort_by_priority: bool,
    ) -> Result<Option<ResourceIndex>> {
        SqliteStorage::find_resource_info(self, key, types, exclude_extensions, sort_by_priority)
            .await
    }

    async fn find_resource_infos(
        &self,
        key: &str,
        types: Option<&[&str]>,
        limit: Option<usize>,
    ) -> Result<Vec<ResourceIndex>> {
        SqliteStorage::find_resource_infos(self, key, types, limit).await
    }

    async fn list_base_resource_type_names(&self, fhir_version: &str) -> Result<Vec<String>> {
        SqliteStorage::list_base_resource_type_names(self, fhir_version).await
    }

    async fn get_resource(&self, resource_index: &ResourceIndex) -> Result<FhirResource> {
        SqliteStorage::get_resource(self, resource_index).await
    }

    async fn get_cache_entries(&self) -> Vec<ResourceIndex> {
        SqliteStorage::get_cache_entries(self).await
    }

    async fn get_cache_entries_of_types(&self, resource_types: &[String]) -> Vec<ResourceIndex> {
        SqliteStorage::get_cache_entries_of_types(self, resource_types).await
    }

    async fn find_by_type_and_package(
        &self,
        resource_type: &str,
        package_name: &str,
    ) -> Result<Vec<ResourceIndex>> {
        SqliteStorage::find_by_type_and_package(self, resource_type, package_name).await
    }

    async fn list_packages(&self) -> Result<Vec<PackageInfo>> {
        SqliteStorage::list_packages(self).await
    }

    async fn set_package_priority(
        &self,
        package_name: &str,
        package_version: &str,
        priority: i32,
    ) -> Result<()> {
        SqliteStorage::set_package_priority(self, package_name, package_version, priority).await
    }
}

// Implement PackageStore trait for SqliteStorage
#[async_trait::async_trait]
impl crate::traits::PackageStore for SqliteStorage {
    async fn add_package(&self, package: &crate::package::ExtractedPackage) -> Result<()> {
        self.index_packages(vec![package]).await.map(|_| ())
    }

    async fn remove_package(&self, name: &str, version: &str) -> Result<bool> {
        SqliteStorage::remove_package(self, name, version).await
    }

    async fn find_resource(&self, canonical_url: &str) -> Result<Option<ResourceIndex>> {
        SqliteStorage::find_resource(self, canonical_url).await
    }

    async fn list_packages(&self) -> Result<Vec<PackageInfo>> {
        SqliteStorage::list_packages(self).await
    }

    async fn has_package(&self, name: &str, version: &str) -> Result<bool> {
        SqliteStorage::has_package(self, name, version).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn config(dir: &TempDir) -> StorageConfig {
        StorageConfig {
            cache_dir: dir.path().join("cache"),
            packages_dir: dir.path().join("packages"),
            max_cache_size: "100MB".to_string(),
            connection_pool_size: 2,
            fhir_cache_compat: false,
        }
    }

    fn db_path(dir: &TempDir) -> PathBuf {
        dir.path().join("packages").join("storage.db")
    }

    fn empty_package(dir: &TempDir, name: &str) -> ExtractedPackage {
        ExtractedPackage {
            name: name.to_owned(),
            version: "1.0.0".into(),
            manifest: serde_json::from_value(serde_json::json!({
                "name": name, "version": "1.0.0", "fhirVersions": ["4.0.1"]
            }))
            .unwrap(),
            extraction_path: dir.path().to_path_buf(),
            resources: Vec::new(),
            raw_bytes: HashMap::new(),
        }
    }

    #[tokio::test]
    async fn exact_content_follows_the_selected_row_and_reads_the_store_each_time() {
        use crate::traits::SearchStorage;
        let dir = TempDir::new().unwrap();
        let storage = SqliteStorage::new(config(&dir)).await.unwrap();
        let url = "https://example.org/ValueSet/color";
        for (name, release, version) in [("v4.pkg", "4.0.1", "1.0.0"), ("v5.pkg", "5.0.0", "2.0.0")]
        {
            let mut package = empty_package(&dir, name);
            package.manifest.fhir_versions = Some(vec![release.into()]);
            package.resources.push(FhirResource {
                resource_type: "ValueSet".into(),
                id: "color".into(),
                url: Some(url.into()),
                version: Some(version.into()),
                content: serde_json::json!({
                    "resourceType":"ValueSet", "url":url, "version":version,
                    "publisher":"Équipe 文", "description":"line\n2"
                }),
                file_path: dir.path().join(format!("{name}.json")),
            });
            storage.add_package(package).await.unwrap();
        }
        let (latest, resource) = storage
            .find_resource_with_content(url, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest.package_name, "v5.pkg");
        assert_eq!(resource.content["version"], "2.0.0");
        assert_eq!(resource.content["publisher"], "Équipe 文");
        let (r4, resource) = storage
            .find_resource_with_content(url, Some("4.0.1"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r4.package_name, "v4.pkg");
        assert_eq!(resource.content["version"], "1.0.0");
        assert_eq!(
            resource.content,
            storage.get_resource(&r4).await.unwrap().content
        );
        assert!(
            storage
                .find_resource_with_content(url, Some("4.3.0"))
                .await
                .unwrap()
                .is_none()
        );
        storage
            .set_package_priority("v4.pkg", "1.0.0", 10)
            .await
            .unwrap();
        let (preferred, resource) = storage
            .find_resource_with_content(url, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(preferred.package_name, "v4.pkg");
        assert_eq!(resource.content["version"], "1.0.0");
        // A missing or corrupt selected file must still be reported. Never
        // reuse a previous body or silently switch to the other package.
        std::fs::write(&preferred.file_path, b"{\"id\":\"\xff\"}").unwrap();
        let error = storage
            .find_resource_with_content(url, None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Failed to parse resource JSON"));
        std::fs::remove_file(&preferred.file_path).unwrap();
        assert!(storage.find_resource_with_content(url, None).await.is_err());
        assert!(
            storage
                .find_resource_with_content(url, Some("5.0.0"))
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn exact_content_uses_legacy_path_for_absent_or_missing_blob() {
        use crate::traits::SearchStorage;
        let dir = TempDir::new().unwrap();
        let storage = SqliteStorage::new(config(&dir)).await.unwrap();
        let url = "https://example.org/ValueSet/legacy";
        let mut package = empty_package(&dir, "legacy.pkg");
        let path = dir.path().join("legacy.json");
        package.resources.push(FhirResource {
            resource_type: "ValueSet".into(),
            id: "legacy".into(),
            url: Some(url.into()),
            version: None,
            content: serde_json::json!({"resourceType":"ValueSet","url":url,"name":"Current"}),
            file_path: path.clone(),
        });
        storage.add_package(package).await.unwrap();
        std::fs::write(&path, br#"{"resourceType":"ValueSet","name":"Legacy"}"#).unwrap();
        let legacy = path.to_string_lossy().into_owned();
        storage
            .with_connection(move |conn| {
                conn.execute("UPDATE resources SET content_path = ?1", [legacy])
            })
            .await
            .unwrap();
        let (index, resource) = storage
            .find_resource_with_content(url, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(index.file_path, path);
        assert_eq!(resource.content["name"], "Current");
        for hash in [Some("0".repeat(64)), None] {
            storage
                .with_connection(move |conn| {
                    conn.execute("UPDATE resources SET blob_hash = ?1", [hash])
                })
                .await
                .unwrap();
            let (index, resource) = storage
                .find_resource_with_content(url, None)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(resource.content["name"], "Legacy");
            assert_eq!(
                resource.content,
                storage.get_resource(&index).await.unwrap().content
            );
        }
    }

    #[tokio::test]
    async fn sqlite_batch_rolls_back_earlier_packages_on_an_indexing_failure() {
        let dir = TempDir::new().unwrap();
        let storage = crate::unified_storage::UnifiedStorage::new(config(&dir))
            .await
            .unwrap();
        let sqlite = storage.sqlite_backend().unwrap();
        sqlite
            .with_connection(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER reject_test_package BEFORE INSERT ON packages
             WHEN NEW.name = 'second.pkg'
             BEGIN SELECT RAISE(ABORT, 'second package failed'); END;",
                )
            })
            .await
            .unwrap();
        let result = storage
            .add_packages_batch(vec![
                empty_package(&dir, "first.pkg"),
                empty_package(&dir, "second.pkg"),
            ])
            .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("second package failed")
        );
        assert!(sqlite.list_packages().await.unwrap().is_empty());
        assert!(
            sqlite
                .package_files("first.pkg", "1.0.0")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn sqlite_batch_keeps_existing_install_metadata_and_the_first_copy_of_a_duplicate() {
        let dir = TempDir::new().unwrap();
        let storage = SqliteStorage::new(config(&dir)).await.unwrap();
        let first = empty_package(&dir, "first.pkg");
        storage.add_package(first.clone()).await.unwrap();
        storage
            .set_package_priority(&first.name, &first.version, 8)
            .await
            .unwrap();
        storage
            .record_install_provenance(
                &first.name,
                &first.version,
                "https://registry.example",
                "https://registry.example/p",
                "sha512-AAAA",
                None,
                Some("4.0.1"),
                &[],
            )
            .await
            .unwrap();
        let mut changed = first.clone();
        changed.manifest.fhir_versions = Some(vec!["5.0.0".to_owned()]);
        let second = empty_package(&dir, "second.pkg");
        let mut duplicate = second.clone();
        duplicate.manifest.fhir_versions = Some(vec!["5.0.0".to_owned()]);
        storage
            .add_packages_batch(vec![changed, second, duplicate])
            .await
            .unwrap();
        let packages = storage.list_packages().await.unwrap();
        assert_eq!(packages.len(), 2);
        assert!(packages.iter().all(|p| p.fhir_version == "4.0.1"));
        let prov = storage
            .get_install_provenance(&first.name, &first.version)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prov.integrity, "sha512-AAAA");
        let priority: i32 = storage
            .with_connection(|conn| {
                conn.query_row(
                    "SELECT priority FROM packages WHERE name='first.pkg'",
                    [],
                    |row| row.get(0),
                )
            })
            .await
            .unwrap();
        assert_eq!(priority, 8);
    }

    async fn schema_version(storage: &SqliteStorage) -> String {
        storage
            .with_connection(|conn| {
                conn.query_row(
                    "SELECT value FROM metadata WHERE key = 'schema_version'",
                    [],
                    |row| row.get(0),
                )
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn fresh_database_initializes_at_current_version() {
        let dir = TempDir::new().unwrap();
        let storage = SqliteStorage::new(config(&dir)).await.unwrap();
        assert_eq!(schema_version(&storage).await, SCHEMA_VERSION.to_string());
    }

    #[tokio::test]
    async fn version_mismatch_errors_and_preserves_data() {
        let dir = TempDir::new().unwrap();
        let cfg = config(&dir);
        let storage = SqliteStorage::new(cfg.clone()).await.unwrap();
        storage
            .with_connection(|conn| {
                conn.execute(
                    "UPDATE metadata SET value = '1' WHERE key = 'schema_version'",
                    [],
                )?;
                conn.execute(
                    "INSERT INTO packages \
                     (name, version, manifest_hash, installed_at, resource_count) \
                     VALUES ('test.pkg', '1.0.0', 'hash', '2026-01-01', 0)",
                    [],
                )?;
                Ok(())
            })
            .await
            .unwrap();
        drop(storage);

        let err = SqliteStorage::new(cfg.clone())
            .await
            .err()
            .expect("expected schema mismatch error");
        assert!(matches!(
            err,
            FcmError::Storage(StorageError::UnsupportedSchemaVersion {
                current: 1,
                required: SCHEMA_VERSION,
                ..
            })
        ));

        // The failed open must not have touched the data.
        let conn = rusqlite::Connection::open(db_path(&dir)).unwrap();
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM packages", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 1);
        let version: String = conn
            .query_row(
                "SELECT value FROM metadata WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(version, "1");
        drop(conn);

        // Explicit reset rebuilds the schema and repopulates the marker.
        let storage = SqliteStorage::reset(cfg).await.unwrap();
        assert_eq!(schema_version(&storage).await, SCHEMA_VERSION.to_string());
        assert!(storage.list_packages().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn legacy_unversioned_database_errors() {
        let dir = TempDir::new().unwrap();
        let cfg = config(&dir);
        std::fs::create_dir_all(cfg.packages_dir.clone()).unwrap();
        let conn = rusqlite::Connection::open(db_path(&dir)).unwrap();
        conn.execute_batch(
            "CREATE TABLE packages (rowid INTEGER PRIMARY KEY, name TEXT NOT NULL);",
        )
        .unwrap();
        drop(conn);

        let err = SqliteStorage::new(cfg.clone())
            .await
            .err()
            .expect("expected legacy schema error");
        assert!(matches!(
            err,
            FcmError::Storage(StorageError::UnsupportedSchemaVersion { current: 0, .. })
        ));

        SqliteStorage::reset(cfg).await.unwrap();
    }
}
