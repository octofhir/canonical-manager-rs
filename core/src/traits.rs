//! Storage backend traits.
//!
//! # Stability contract
//!
//! These trait signatures are **frozen for downstream backends**. The
//! crate has at least one external consumer that implements
//! [`PackageStore`] and [`SearchStorage`] against a Postgres backend.
//! Adding methods is a breaking change for those consumers.
//!
//! Schema-level changes inside the bundled SQLite backend
//! (`crate::sqlite_storage`) — including the new P2 virtual-store
//! tables (`blobs`, `package_files`, `tarballs`, `package_provenance`) —
//! are intentionally *not* surfaced on these traits. The new tables are
//! SQLite-implementation detail; backends are free to use whatever
//! addressing they want internally (Postgres LO storage, filesystem
//! CAS, etc.) as long as they honour the trait contract below.
//!
//! Likewise, [`crate::store`] (file-level CAS, linker, lockfile,
//! per-package install lock) lives in the install pipeline above this
//! trait; backends are not required to integrate with it.
//!
//! If a P3+ refactor needs to grow the trait, prefer:
//! 1. Default-method extension (preserves source compat for impls).
//! 2. New trait composition (e.g. `BlobStore` extending `SearchStorage`).
//! Avoid breaking changes; coordinate with downstream impls if unavoidable.

use crate::domain::{PackageInfo, ResourceIndex};
use crate::error::Result;
use crate::package::FhirResource;

// Domain traits to decouple infrastructure from callers

pub trait Registry {
    fn get_package_metadata(
        &self,
        name: &str,
        version: &str,
    ) -> crate::error::Result<crate::registry::PackageMetadata>;
    fn download_package(
        &self,
        spec: &crate::config::PackageSpec,
    ) -> crate::error::Result<crate::registry::PackageDownload>;
}

#[async_trait::async_trait]
pub trait AsyncRegistry {
    async fn get_package_metadata(
        &self,
        name: &str,
        version: &str,
    ) -> crate::error::Result<crate::registry::PackageMetadata>;
    async fn download_package(
        &self,
        spec: &crate::config::PackageSpec,
    ) -> crate::error::Result<crate::registry::PackageDownload>;

    /// Versions of `name` the registry publishes, newest first. A registry that cannot list
    /// versions keeps this default, an error.
    async fn list_versions(&self, name: &str) -> crate::error::Result<Vec<String>> {
        let _ = name;
        Err(crate::CanonicalManager::registry_unavailable())
    }

    /// Packages whose name matches `query`. A registry that cannot search keeps this default,
    /// an error.
    async fn search_packages(
        &self,
        query: &str,
    ) -> crate::error::Result<Vec<crate::registry::PackageInfo>> {
        let _ = query;
        Err(crate::CanonicalManager::registry_unavailable())
    }
}

#[async_trait::async_trait]
pub trait PackageStore {
    async fn add_package(&self, package: &crate::package::ExtractedPackage) -> Result<()>;
    async fn remove_package(&self, name: &str, version: &str) -> Result<bool>;
    async fn find_resource(&self, canonical_url: &str) -> Result<Option<ResourceIndex>>;
    async fn list_packages(&self) -> Result<Vec<PackageInfo>>;

    /// Point lookup for installed-package existence.
    ///
    /// Default implementation scans `list_packages()`; backends are
    /// encouraged to override with an indexed `SELECT 1 ... LIMIT 1`.
    /// Default keeps the trait source-compatible for downstream impls.
    async fn has_package(&self, name: &str, version: &str) -> Result<bool> {
        let packages = self.list_packages().await?;
        Ok(packages
            .iter()
            .any(|p| p.name == name && p.version == version))
    }
}

/// Trait for search storage operations.
///
/// This trait abstracts the storage backend used for resolving canonical URLs
/// and searching FHIR resources. It allows different implementations (SQLite,
/// PostgreSQL, etc.) to be used interchangeably.
#[async_trait::async_trait]
pub trait SearchStorage: Send + Sync {
    /// Find a resource by its canonical URL
    async fn find_resource(&self, canonical_url: &str) -> Result<Option<ResourceIndex>>;

    /// Find a resource by canonical URL and FHIR version
    async fn find_resource_with_fhir_version(
        &self,
        canonical_url: &str,
        fhir_version: &str,
    ) -> Result<Option<ResourceIndex>>;

    /// Return an exact match and its full content. The default preserves the
    /// separate index and content lookups for existing backends. A backend
    /// that already has the address can avoid a second index query.
    async fn find_resource_with_content(
        &self,
        canonical_url: &str,
        fhir_version: Option<&str>,
    ) -> Result<Option<(ResourceIndex, FhirResource)>> {
        let entry = match fhir_version {
            Some(release) => {
                self.find_resource_with_fhir_version(canonical_url, release)
                    .await?
            }
            None => self.find_resource(canonical_url).await?,
        };
        let Some(entry) = entry else { return Ok(None) };
        let resource = self.get_resource(&entry).await?;
        Ok(Some((entry, resource)))
    }

    /// Find all resources matching a base URL pattern
    async fn find_by_base_url(&self, base_url: &str) -> Result<Vec<ResourceIndex>>;

    /// Find the latest resource version by base URL
    async fn find_latest_by_base_url(&self, base_url: &str) -> Result<Option<ResourceIndex>>;

    /// Find a resource by its name field (case-insensitive)
    async fn find_resource_by_name(&self, name: &str) -> Result<Option<ResourceIndex>>;

    /// Find resources by exact resource type and ID match (case-insensitive)
    async fn find_by_type_and_id(
        &self,
        resource_type: String,
        id: String,
    ) -> Result<Vec<ResourceIndex>>;

    /// Find resources by exact resource type and name match (case-insensitive)
    async fn find_by_type_and_name(
        &self,
        resource_type: String,
        name: String,
    ) -> Result<Vec<ResourceIndex>>;

    /// Find all resources by resource type and package name
    /// This queries the database directly without any caching
    async fn find_by_type_and_package(
        &self,
        resource_type: &str,
        package_name: &str,
    ) -> Result<Vec<ResourceIndex>>;

    /// Find resource by key with type filtering and priority ordering
    async fn find_resource_info(
        &self,
        key: &str,
        types: Option<&[&str]>,
        exclude_extensions: bool,
        sort_by_priority: bool,
    ) -> Result<Option<ResourceIndex>>;

    /// Find all matching resources by key with type filtering
    async fn find_resource_infos(
        &self,
        key: &str,
        types: Option<&[&str]>,
        limit: Option<usize>,
    ) -> Result<Vec<ResourceIndex>>;

    /// List all base FHIR resource type names for a given FHIR version
    async fn list_base_resource_type_names(&self, fhir_version: &str) -> Result<Vec<String>>;

    /// Get the full FHIR resource content from a resource index
    async fn get_resource(&self, resource_index: &ResourceIndex) -> Result<FhirResource>;

    /// Get all cache entries (for building text index)
    /// Returns Vec to avoid deduplication when same URL exists in multiple packages
    async fn get_cache_entries(&self) -> Vec<ResourceIndex>;

    /// The cache entries of the given resource types, all of them when `resource_types` is
    /// empty. Searches that name a type use this, so a storage that can filter by type itself
    /// (an indexed column) should: the default reads every entry and filters in memory.
    async fn get_cache_entries_of_types(&self, resource_types: &[String]) -> Vec<ResourceIndex> {
        let entries = self.get_cache_entries().await;
        if resource_types.is_empty() {
            return entries;
        }
        entries
            .into_iter()
            .filter(|entry| resource_types.contains(&entry.resource_type))
            .collect()
    }

    /// List all installed packages
    async fn list_packages(&self) -> Result<Vec<PackageInfo>>;

    /// Set package priority (higher = more preferred for resolution)
    async fn set_package_priority(
        &self,
        package_name: &str,
        package_version: &str,
        priority: i32,
    ) -> Result<()>;
}
