//! Unified storage system supporting multiple backends
//!
//! This module provides a trait-based storage interface that can work with
//! different storage backends (SQLite, PostgreSQL, etc.).
//!
//! When the `sqlite` feature is enabled, a convenience `new()` method is available
//! that creates a SQLite-backed storage. Otherwise, use `new_with_custom_storage()`
//! to provide your own storage implementation.

use crate::domain::{PackageInfo, ResourceIndex};
use crate::error::Result;
use crate::package::ExtractedPackage;
use std::sync::Arc;
use tracing::info;

#[cfg(feature = "sqlite")]
use crate::config::StorageConfig;
#[cfg(feature = "sqlite")]
use crate::sqlite_storage::SqliteStorage;

/// Storage statistics
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct StorageStats {
    pub package_count: usize,
    pub resource_count: usize,
    pub storage_size_bytes: u64,
}

/// Integrity report for storage validation
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct IntegrityReport {
    pub is_valid: bool,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

/// Unified storage system supporting multiple storage backends via traits
pub struct UnifiedStorage {
    /// Package storage using trait object (SQLite, PostgreSQL, etc.)
    package_store: Arc<dyn crate::traits::PackageStore + Send + Sync>,
    /// Search storage using trait object
    search_storage: Arc<dyn crate::traits::SearchStorage + Send + Sync>,
    /// Direct handle to the bundled SQLite backend, when used.
    ///
    /// `None` for custom backends (e.g. Postgres) plumbed through
    /// [`Self::new_with_custom_storage`]. Lets the install pipeline
    /// reach SQLite-specific functionality — install provenance,
    /// content-addressable store integration — without growing the
    /// frozen [`crate::traits::PackageStore`] / [`crate::traits::SearchStorage`]
    /// trait surface.
    #[cfg(feature = "sqlite")]
    sqlite_backend: Option<Arc<SqliteStorage>>,
}

impl UnifiedStorage {
    /// Get search storage as trait object (for use with resolver and search engine)
    pub fn search_storage(&self) -> Arc<dyn crate::traits::SearchStorage + Send + Sync> {
        self.search_storage.clone()
    }

    /// Create a new unified storage system with SQLite backend
    ///
    /// **Requires the `sqlite` feature to be enabled.**
    ///
    /// This is a convenience method for CLI usage and simple applications.
    /// For custom storage backends (PostgreSQL, etc.), use [`Self::new_with_custom_storage`].
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::unified_storage::UnifiedStorage;
    /// # use octofhir_canonical_core::config::StorageConfig;
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let config = StorageConfig::default();
    /// let storage = UnifiedStorage::new(config).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "sqlite")]
    pub async fn new(config: StorageConfig) -> Result<Self> {
        Self::new_with_durability(config, true).await
    }

    /// Like [`Self::new`] but threads a `durable` flag through to the
    /// underlying `SqliteStorage`. See
    /// [`crate::config::OptimizationConfig::durable_writes`].
    #[cfg(feature = "sqlite")]
    pub async fn new_with_durability(config: StorageConfig, durable: bool) -> Result<Self> {
        let sqlite_storage =
            Arc::new(SqliteStorage::new_with_durability(config.clone(), durable).await?);
        Ok(Self {
            package_store: sqlite_storage.clone(),
            search_storage: sqlite_storage.clone(),
            sqlite_backend: Some(sqlite_storage),
        })
    }

    /// Access the bundled SQLite backend, if present.
    ///
    /// Returns `None` for custom (Postgres etc.) backends. Callers that
    /// need SQLite-specific features (install provenance, CAS) should
    /// gracefully degrade when this returns `None`.
    #[cfg(feature = "sqlite")]
    pub fn sqlite_backend(&self) -> Option<&Arc<SqliteStorage>> {
        self.sqlite_backend.as_ref()
    }

    /// Create a new unified storage system with custom storage backends
    ///
    /// **Available without any feature flags.**
    ///
    /// This method allows you to provide your own storage implementations
    /// (PostgreSQL, custom databases, etc.) that implement the [`crate::traits::PackageStore`]
    /// and [`crate::traits::SearchStorage`] traits.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// # use octofhir_canonical_core::unified_storage::UnifiedStorage;
    /// # use std::sync::Arc;
    /// // Assuming you have custom storage implementations
    /// let package_store = Arc::new(MyCustomPackageStore::new());
    /// let search_storage = Arc::new(MyCustomSearchStorage::new());
    ///
    /// let storage = UnifiedStorage::new_with_custom_storage(
    ///     package_store,
    ///     search_storage,
    /// );
    /// ```
    pub fn new_with_custom_storage(
        package_store: Arc<dyn crate::traits::PackageStore + Send + Sync>,
        search_storage: Arc<dyn crate::traits::SearchStorage + Send + Sync>,
    ) -> Self {
        Self {
            package_store,
            search_storage,
            #[cfg(feature = "sqlite")]
            sqlite_backend: None,
        }
    }

    /// Add a package to storage
    pub async fn add_package(&self, package: &ExtractedPackage) -> Result<()> {
        let package_name = package.name.clone();
        self.package_store.add_package(package).await?;
        info!("Package {} added to storage", package_name);
        Ok(())
    }

    /// The bundled SQLite backend commits the batch of package indexes
    /// atomically. Custom backends use their individual package writes.
    pub async fn add_packages_batch(&self, packages: Vec<ExtractedPackage>) -> Result<()> {
        #[cfg(feature = "sqlite")]
        if let Some(sqlite) = self.sqlite_backend() {
            return sqlite.add_packages_batch(packages).await;
        }
        let package_count = packages.len();
        for package in &packages {
            self.package_store.add_package(package).await?;
        }
        info!("Batch added {} packages to storage", package_count);
        Ok(())
    }

    /// Remove a package from storage
    pub async fn remove_package(&self, name: &str, version: &str) -> Result<bool> {
        self.package_store.remove_package(name, version).await
    }

    /// List all packages
    pub async fn list_packages(&self) -> Result<Vec<PackageInfo>> {
        self.package_store.list_packages().await
    }

    /// Point lookup: does `(name, version)` exist in the package store?
    pub async fn has_package(&self, name: &str, version: &str) -> Result<bool> {
        self.package_store.has_package(name, version).await
    }

    /// Find a resource by canonical URL
    pub async fn find_resource(&self, canonical_url: &str) -> Result<Option<ResourceIndex>> {
        self.package_store.find_resource(canonical_url).await
    }

    /// Count installed packages and resources. The bundled SQLite backend
    /// also reports the main database file and indexed payload sizes.
    pub async fn get_unified_stats(&self) -> Result<UnifiedStorageStats> {
        #[cfg(feature = "sqlite")]
        if let Some(sqlite) = &self.sqlite_backend {
            let stats = sqlite.get_stats().await?;
            let payload_bytes = sqlite.indexed_payload_bytes().await?;
            return Ok(UnifiedStorageStats {
                package_stats: StorageStats {
                    package_count: stats.package_count,
                    resource_count: stats.resource_count,
                    storage_size_bytes: stats.storage_size_bytes,
                },
                total_size_bytes: stats.storage_size_bytes.saturating_add(payload_bytes),
            });
        }
        // The portable PackageStore contract has no byte-size operation.
        let packages = self.list_packages().await?;
        Ok(UnifiedStorageStats {
            package_stats: StorageStats {
                package_count: packages.len(),
                resource_count: packages.iter().map(|p| p.resource_count).sum(),
                storage_size_bytes: 0,
            },
            total_size_bytes: 0,
        })
    }

    /// Check the SQLite database and the size and hash of every indexed
    /// resource and manifest blob. This is a read-only scan. Custom storage
    /// exposes only the package listing through the portable interface.
    pub async fn integrity_check(&self) -> Result<UnifiedIntegrityReport> {
        #[cfg(feature = "sqlite")]
        if let Some(sqlite) = &self.sqlite_backend {
            use crate::sqlite_storage::BlobMismatchKind;
            let report = sqlite.integrity_check().await?;
            let mut errors = report.errors;
            if report.is_valid {
                for mismatch in sqlite.verify_blobs().await? {
                    let detail = match mismatch.kind {
                        BlobMismatchKind::Missing(reason) => format!("cannot read blob ({reason})"),
                        BlobMismatchKind::SizeMismatch { want, got } => {
                            format!("expected {want} bytes, found {got}")
                        }
                        BlobMismatchKind::HashMismatch { got } => {
                            format!("hash mismatch, found {got}")
                        }
                    };
                    errors.push(format!("Blob {}: {detail}", mismatch.hash));
                }
            }
            return Ok(UnifiedIntegrityReport {
                package_integrity: IntegrityReport {
                    is_valid: report.is_valid && errors.is_empty(),
                    errors,
                    warnings: report.warnings,
                },
                recommendations: Vec::new(),
            });
        }
        self.list_packages().await?;
        Ok(UnifiedIntegrityReport {
            package_integrity: IntegrityReport {
                is_valid: true,
                errors: vec![],
                warnings: vec![
                    "Only the package listing was checked for this custom storage backend.".into(),
                ],
            },
            recommendations: vec![],
        })
    }

    /// Run SQLite compaction and refresh planner statistics. Custom storage
    /// backends manage their own compaction.
    pub async fn compact(&self) -> Result<()> {
        #[cfg(feature = "sqlite")]
        if let Some(sqlite) = &self.sqlite_backend {
            return sqlite.compact().await;
        }
        info!("Custom storage manages its own compaction");
        Ok(())
    }
}

#[async_trait::async_trait]
impl crate::traits::PackageStore for UnifiedStorage {
    async fn add_package(&self, package: &ExtractedPackage) -> crate::error::Result<()> {
        self.add_package(package).await
    }

    async fn remove_package(&self, name: &str, version: &str) -> crate::error::Result<bool> {
        self.remove_package(name, version).await
    }

    async fn find_resource(
        &self,
        canonical_url: &str,
    ) -> crate::error::Result<Option<ResourceIndex>> {
        self.find_resource(canonical_url).await
    }

    async fn list_packages(&self) -> crate::error::Result<Vec<PackageInfo>> {
        self.list_packages().await
    }
}

/// Storage statistics
#[derive(Debug, Clone)]
pub struct UnifiedStorageStats {
    /// Package and resource counts and the SQLite database file size.
    pub package_stats: StorageStats,
    /// Main SQLite file plus the recorded size of unique blobs and tarballs.
    /// Excludes journals, extra copies and filesystem allocation overhead.
    /// Custom backends without size reporting return zero.
    pub total_size_bytes: u64,
}

/// Integrity report
#[derive(Debug, Clone)]
pub struct UnifiedIntegrityReport {
    pub package_integrity: IntegrityReport,
    pub recommendations: Vec<String>,
}

impl UnifiedIntegrityReport {
    pub fn is_healthy(&self) -> bool {
        self.package_integrity.is_valid
    }

    pub fn total_issues(&self) -> usize {
        self.package_integrity.errors.len() + self.package_integrity.warnings.len()
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::UnifiedStorage;
    use crate::{CanonicalManager, FcmConfig};
    use tempfile::TempDir;

    async fn populated() -> (TempDir, CanonicalManager) {
        let dir = TempDir::new().unwrap();
        let manager = CanonicalManager::new(FcmConfig::test_config(dir.path()))
            .await
            .unwrap();
        let source = dir.path().join("source");
        tokio::fs::create_dir(&source).await.unwrap();
        tokio::fs::write(
            source.join("package.json"),
            br#"{"name":"example.ig","version":"1.0.0","fhirVersions":["4.0.1"],"type":"fhir.ig"}"#,
        )
        .await
        .unwrap();
        tokio::fs::write(source.join("ValueSet-one.json"), br#"{"resourceType":"ValueSet","id":"one","url":"http://example.org/ValueSet/one","status":"active"}"#).await.unwrap();
        manager.load_from_directory(&source, None).await.unwrap();
        (dir, manager)
    }

    #[tokio::test]
    async fn unified_stats_and_compaction_reach_the_bundled_backend() {
        let (dir, manager) = populated().await;
        let stats = manager.get_unified_storage_stats().await.unwrap();
        assert_eq!(stats.package_stats.package_count, 1);
        assert_eq!(stats.package_stats.resource_count, 1);
        assert!(stats.package_stats.storage_size_bytes > 0);
        assert!(stats.total_size_bytes > stats.package_stats.storage_size_bytes);

        manager.compact_storage().await.unwrap();
        let db = rusqlite::Connection::open(dir.path().join("packages/storage.db")).unwrap();
        let analyzed: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_stat1 WHERE tbl = 'packages')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(analyzed, "compaction must run the backend's ANALYZE");
        assert!(
            manager
                .resolve("http://example.org/ValueSet/one")
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn unified_integrity_detects_an_altered_resource_even_at_the_same_size() {
        let (dir, manager) = populated().await;
        let initial = manager.integrity_check_unified().await.unwrap();
        assert!(initial.is_healthy());
        assert_eq!(initial.total_issues(), 0);
        let row = manager
            .storage()
            .find_resource("http://example.org/ValueSet/one")
            .await
            .unwrap()
            .unwrap();
        assert!(row.file_path.starts_with(dir.path()));
        let mut bytes = tokio::fs::read(&row.file_path).await.unwrap();
        bytes[0] ^= 1;
        tokio::fs::write(&row.file_path, &bytes).await.unwrap();
        let report = manager.integrity_check_unified().await.unwrap();
        assert!(!report.is_healthy());
        assert_eq!(report.total_issues(), 1);
        assert!(report.package_integrity.errors[0].contains("hash"));
        assert_eq!(tokio::fs::read(&row.file_path).await.unwrap(), bytes);
    }
    #[tokio::test]
    async fn portable_stats_use_the_package_listing_and_disclose_limits() {
        let (_dir, manager) = populated().await;
        let backend = manager.storage().sqlite_backend().unwrap();
        let custom = UnifiedStorage::new_with_custom_storage(backend.clone(), backend.clone());
        let stats = custom.get_unified_stats().await.unwrap();
        assert_eq!(stats.package_stats.package_count, 1);
        assert_eq!(stats.package_stats.resource_count, 1);
        assert_eq!(stats.total_size_bytes, 0);
        let report = custom.integrity_check().await.unwrap();
        assert_eq!(report.package_integrity.warnings.len(), 1);
    }
}
