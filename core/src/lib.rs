//! # FHIR Canonical Manager
//!
//! A library-first solution for managing FHIR Implementation Guide packages,
//! providing fast canonical URL resolution and resource search capabilities.
//!
//! ## Module map (cheat sheet)
//!
//! | What you want to find | Module |
//! |---|---|
//! | Top-level facade ([`CanonicalManager`]) | this crate root |
//! | Configuration types ([`FcmConfig`], [`config::RegistryConfig`], …) | [`config`] |
//! | Error enums (typed at lib boundary) | [`error`] |
//! | Legacy concrete NPM registry client | [`registry`] |
//! | New trait + per-protocol registry clients (Npm/Packages2/GetIg/Redundant) | `registry_clients` |
//! | Canonical URL resolver | [`resolver`] |
//! | Full-text search engine | [`search`] |
//! | Package extraction (.tgz → resources) | [`package`] |
//! | SQLite storage + indexes | `sqlite_storage` (feature `sqlite`) |
//! | Storage facade over `PackageStore` + `SearchStorage` traits | [`unified_storage`] |
//! | Storage trait abstractions for custom backends | [`traits`] |
//! | Install progress event types | [`progress`] |
//! | Domain types (canonical URL, FHIR version, package info) | [`domain`] |
//! | CLI subcommands (feature `cli`) | `cli` |
//!
//! ## Features
//!
//! This crate supports several optional features:
//!
//! - **`http`** (opt-in): Enables HTTP registry clients and TLS.
//! - **`sqlite`** (opt-in): Enables SQLite storage backend
//!   - Provides `SqliteStorage` implementation
//!   - Required for `CanonicalManager::new` and `unified_storage::UnifiedStorage::new`
//! - **`cli`** (opt-in): Enables the command-line interface
//!   - Automatically enables the `sqlite` and `http` features
//! - **`fuzzy-search`**: Enables fuzzy matching for canonical URL resolution
//! - **`metrics`**: Enables performance metrics collection
//!
//! ## Storage Backend
//!
//! ### With SQLite (`sqlite` feature)
//!
//! When the `sqlite` feature is enabled, CanonicalManager uses **SQLite storage** for package and resource management:
//! - Fast canonical URL lookups with B-tree indexes (O(1) average query time)
//! - WAL mode for better concurrency and crash recovery
//! - Single-query JOINs for efficient resolution
//! - Atomic transactions for data consistency
//!
//! ### With Custom Storage
//!
//! You can provide custom storage backends by implementing the [`traits::PackageStore`] and
//! [`traits::SearchStorage`] traits. This is useful when integrating with FHIR servers or
//! applications that use different storage backends (PostgreSQL, MongoDB, etc.).
//!
//! Use [`CanonicalManager::new_with_components`] to provide your custom storage implementation.
//!
//! ## Quick Start (With SQLite)
//!
//! Enable `sqlite` for storage and `http` to install from a registry.
//!
//! ```rust,no_run
//! use octofhir_canonical_core::CanonicalManager;
//!
//! # #[cfg(not(feature = "sqlite"))]
//! # fn main() {}
//! # #[cfg(feature = "sqlite")]
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Create manager with default configuration and SQLite storage
//!     let manager = CanonicalManager::with_default_config().await?;
//!
//!     // Install a package
//!     manager.install_package("hl7.fhir.us.core", "6.1.0").await?;
//!
//!     // Resolve a canonical URL
//!     let resource = manager.resolve("http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient").await?;
//!
//!     // Get search parameters for a resource type
//!     let search_params = manager.get_search_parameters("Patient").await?;
//!     for param in search_params {
//!         println!("{}: {} ({})", param.code, param.name, param.type_field);
//!     }
//!
//!     Ok(())
//! }
//! ```
//!
//! ## Quick Start (With Custom Storage)
//!
//! **Available without the `sqlite` feature.**
//!
//! ```rust,ignore
//! use octofhir_canonical_core::{CanonicalManager, FcmConfig, PackageStore, SearchStorage};
//! use std::sync::Arc;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Create your custom storage implementations
//!     let package_store = Arc::new(MyPostgresPackageStore::new());
//!     let search_storage = Arc::new(MyPostgresSearchStorage::new());
//!     let registry = Arc::new(MyCustomRegistry::new());
//!
//!     let config = FcmConfig::default();
//!     let manager = CanonicalManager::new_with_components(
//!         config,
//!         package_store,
//!         registry,
//!         search_storage,
//!     ).await?;
//!
//!     // Use manager as normal
//!     manager.install_package("hl7.fhir.us.core", "6.1.0").await?;
//!
//!     Ok(())
//! }
//! ```

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]
#![deny(missing_docs)]

#[doc(hidden)]
#[allow(missing_docs)]
pub mod cas_storage;
#[doc(hidden)]
#[allow(missing_docs)]
pub mod change_detection;
#[doc(hidden)]
#[allow(missing_docs)]
pub mod concurrency;
pub mod config;
#[doc(hidden)]
#[allow(missing_docs)]
pub mod config_validator;
pub mod content_hash;
pub mod domain;
pub mod error;
#[cfg(feature = "fuzzy-search")]
#[doc(hidden)]
#[allow(missing_docs)]
pub mod fuzzy;
#[cfg(feature = "cli")]
#[doc(hidden)]
#[allow(missing_docs)]
pub mod output;
#[doc(hidden)]
#[allow(missing_docs)]
pub mod package;
#[doc(hidden)]
#[allow(missing_docs)]
pub mod performance;
pub mod progress;
#[doc(hidden)]
#[allow(missing_docs)]
pub mod registry;
#[cfg(feature = "http")]
pub mod registry_clients;
pub mod resolver;
pub mod search;
#[cfg(feature = "sqlite")]
#[doc(hidden)]
#[allow(missing_docs)]
pub mod sqlite_storage;
#[allow(missing_docs)]
pub mod store;
#[doc(hidden)]
#[allow(missing_docs)]
pub mod traits;
#[doc(hidden)]
#[allow(missing_docs)]
pub mod unified_storage;

#[cfg(feature = "cli")]
#[doc(hidden)]
#[allow(missing_docs)]
pub mod cli;

#[cfg(feature = "cli")]
#[doc(hidden)]
#[allow(missing_docs)]
pub mod cli_error;

// Public facade: configs, domain, resolver/search entrypoints, storage stats, and top-level errors
pub use config::{FcmConfig, OptimizationConfig, PackageSpec, RegistryConfig, StorageConfig};
pub use domain::{
    CanonicalUrl, CanonicalWithVersion, FhirVersion, PackageInfo, PackageVersion, ResourceIndex,
    ResourceMetadata,
};
pub use error::{FcmError, Result};
pub use progress::{
    BroadcastCallback, ChannelCallback, CollectingCallback, FnCallback, InstallEvent,
    InstallProgressCallback, InstallProgressContext,
};
pub use registry::PackageInfo as RegistryPackageInfo;
pub use resolver::{CanonicalResolver, ResourceScope};
pub use search::SearchEngine;
pub use traits::{PackageStore, SearchStorage};
pub use unified_storage::{UnifiedIntegrityReport, UnifiedStorageStats};

// Conditionally export SqliteStorage when sqlite feature is enabled
#[cfg(feature = "sqlite")]
pub use sqlite_storage::SqliteStorage;

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use tokio::fs;
use tracing::{debug, info, warn};

// Internal imports for types no longer re-exported at crate root
use crate::change_detection::PackageChangeDetector;
use crate::config_validator::ValidationResult;
use crate::package::{PackageIndex, PackageManifest};
use crate::performance::{
    PackageOperationType, PerformanceAnalysis, PerformanceConfig, PerformanceMetrics,
    PerformanceMonitor,
};
use crate::unified_storage::UnifiedStorage;

#[cfg(feature = "cli")]
use crate::output::Progress;

#[cfg(feature = "cli")]
use crate::cli::ProgressContext;

/// Bridge between DownloadProgress and InstallProgressCallback.
/// Converts download progress events to install events.
struct DownloadProgressBridge {
    name: String,
    version: String,
    ctx_callback: Arc<dyn crate::progress::InstallProgressCallback>,
}

impl registry::DownloadProgress for DownloadProgressBridge {
    fn on_start(&self, total: Option<u64>) {
        self.ctx_callback
            .on_event(crate::progress::InstallEvent::DownloadStarted {
                package: self.name.clone(),
                version: self.version.clone(),
                current: 0, // Will be set by caller
                total: 0,
                total_bytes: total,
            });
    }

    fn on_progress(&self, downloaded: u64, total: Option<u64>) {
        let percent = if let Some(total) = total {
            if total > 0 {
                ((downloaded as f64 / total as f64) * 100.0).min(100.0) as u8
            } else {
                0
            }
        } else {
            0
        };

        self.ctx_callback
            .on_event(crate::progress::InstallEvent::DownloadProgress {
                package: self.name.clone(),
                version: self.version.clone(),
                downloaded_bytes: downloaded,
                total_bytes: total,
                percent,
            });
    }

    fn on_complete(&self) {
        // Completion is handled by the caller
    }
}

/// Performance metrics for optimization components
#[allow(missing_docs)]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct OptimizationMetrics {
    pub change_detector_cache_size: usize,
    pub incremental_updates_count: usize,
    pub parallel_processing_efficiency: f64,
    pub average_rebuild_time: std::time::Duration,
    pub storage_compression_ratio: f64,
}

/// Status of package changes
#[allow(missing_docs)]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PackageChangeStatus {
    pub package_id: String,
    pub has_changes: bool,
    pub added_files: usize,
    pub modified_files: usize,
    pub removed_files: usize,
}

/// Information about a FHIR SearchParameter
#[allow(missing_docs)]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SearchParameterInfo {
    pub name: String,
    pub code: String,
    pub base: Vec<String>,
    pub type_field: String,
    pub description: Option<String>,
    pub expression: Option<String>,
    pub xpath: Option<String>,
    pub url: Option<String>,
    pub status: Option<String>,
}

impl SearchParameterInfo {
    /// Create from a FHIR resource
    pub fn from_resource(resource: &package::FhirResource) -> Result<Self> {
        let content = &resource.content;

        Ok(Self {
            name: content
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown")
                .to_string(),
            code: content
                .get("code")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            base: content
                .get("base")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .or_else(|| {
                    content
                        .get("base")
                        .and_then(|v| v.as_str())
                        .map(|s| vec![s.to_string()])
                })
                .unwrap_or_default(),
            type_field: content
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("string")
                .to_string(),
            description: content
                .get("description")
                .and_then(|v| v.as_str())
                .map(String::from),
            expression: content
                .get("expression")
                .and_then(|v| v.as_str())
                .map(String::from),
            xpath: content
                .get("xpath")
                .and_then(|v| v.as_str())
                .map(String::from),
            url: content
                .get("url")
                .and_then(|v| v.as_str())
                .map(String::from),
            status: content
                .get("status")
                .and_then(|v| v.as_str())
                .map(String::from),
        })
    }
}

/// Package information for rebuild operations
#[derive(Debug, Clone)]
#[allow(missing_docs)]
pub struct RebuildPackageInfo {
    pub id: String,
    pub path: std::path::PathBuf,
}

impl RebuildPackageInfo {
    /// Construct a fresh `RebuildPackageInfo` from the package id and
    /// extracted-path on disk.
    pub fn new(id: String, path: std::path::PathBuf) -> Self {
        Self { id, path }
    }
}

/// Knobs for [`CanonicalManager::install_packages_batch_with_options`].
///
/// `frozen_lockfile` mirrors pnpm: install proceeds only if the resulting
/// `(name, version, integrity, dependencies)` set matches the on-disk
/// `fcm.lock` byte-for-byte. The on-disk lockfile is never mutated in
/// frozen mode — drift surfaces as
/// [`error::StorageError::LockfileDrift`].
#[derive(Debug, Clone, Default)]
#[allow(missing_docs)]
pub struct InstallOptions {
    pub frozen_lockfile: bool,
    pub project_root: Option<std::path::PathBuf>,
}

/// Main FHIR Canonical Manager
///
/// Provides high-level interface for managing FHIR packages and resolving canonical URLs.
pub struct CanonicalManager {
    config: FcmConfig,
    storage: Arc<UnifiedStorage>, // Optimized unified storage system
    #[cfg(feature = "http")]
    registry_client: Option<registry::RegistryClient>,
    /// Federated registry chain. Populated when `config.registry.extra` is
    /// non-empty so heterogeneous backends (FHIRsmith, get-ig.org S3) can
    /// be dispatched by protocol. When `None`, falls back to the legacy
    /// single-client `registry_client` whose own `fallbacks` field handles
    /// pure NPM-spec mirrors. See `src/registry_clients.rs`.
    #[cfg(feature = "http")]
    registry_chain: Option<Arc<crate::registry_clients::RedundantRegistryClient>>,
    // Optional trait-based components for advanced construction
    registry_dyn: Option<Arc<dyn crate::traits::AsyncRegistry + Send + Sync>>,
    pkg_store_dyn: Option<Arc<dyn crate::traits::PackageStore + Send + Sync>>,
    resolver: CanonicalResolver,
    search_engine: Arc<SearchEngine>,
    // Optimization components
    change_detector: Arc<PackageChangeDetector>,
    // Performance tracking
    performance_monitor: Arc<PerformanceMonitor>,
    /// Cache of `(source_root, target_root) -> Linker`. Populated lazily
    /// by [`Self::linker_for`]. The probe is ~400 µs on APFS (no
    /// reflink); cache hits are sub-µs.
    linker_cache: parking_lot::Mutex<
        std::collections::HashMap<(std::path::PathBuf, std::path::PathBuf), store::Linker>,
    >,
}

impl std::fmt::Debug for CanonicalManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CanonicalManager")
            .field("registry_url", &self.config.registry.url)
            .field("packages_configured", &self.config.packages.len())
            .finish()
    }
}

impl CanonicalManager {
    fn registry_unavailable() -> FcmError {
        crate::error::RegistryError::InvalidMetadata {
            message: "No registry adapter configured; enable HTTP or supply an AsyncRegistry"
                .into(),
        }
        .into()
    }

    async fn registry_metadata(
        &self,
        name: &str,
        version: &str,
    ) -> Result<registry::PackageMetadata> {
        if let Some(registry) = &self.registry_dyn {
            return registry.get_package_metadata(name, version).await;
        }
        #[cfg(feature = "http")]
        if let Some(client) = &self.registry_client {
            return client.get_package_metadata(name, version).await;
        }
        let _ = (name, version);
        Err(Self::registry_unavailable())
    }

    /// Construct a manager for local packages using caller-provided storage.
    ///
    /// Creates no HTTP clients, even when HTTP support is compiled in.
    /// Remote operations return an explicit error. To provide a custom registry,
    /// use [`Self::new_with_components`].
    pub async fn new_with_storage(
        config: FcmConfig,
        package_store: Arc<dyn crate::traits::PackageStore + Send + Sync>,
        search_storage: Arc<dyn crate::traits::SearchStorage + Send + Sync>,
    ) -> Result<Self> {
        Self::new_with_components(
            config,
            package_store,
            Arc::new(registry::OfflineRegistry),
            search_storage,
        )
        .await
    }

    /// Create a new CanonicalManager with the given configuration
    ///
    /// **Requires the `sqlite` feature to be enabled.**
    ///
    /// This method uses **SQLite storage** by default for package and resource management.
    /// For custom storage backends (without the sqlite feature), use [`CanonicalManager::new_with_components`].
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use octofhir_canonical_core::{CanonicalManager, FcmConfig};
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let config = FcmConfig::default();
    /// let manager = CanonicalManager::new(config).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "sqlite")]
    pub async fn new(mut config: FcmConfig) -> Result<Self> {
        // Add early timeout check for CI/test environments to avoid hanging
        if std::env::var("CI").is_ok() || std::env::var("FHIRPATH_QUICK_INIT").is_ok() {
            info!("Quick initialization mode detected (CI or FHIRPATH_QUICK_INIT set)");
            // Use minimal configuration for quick initialization
            config.optimization.parallel_workers = 1;
            config.optimization.enable_metrics = false;
            // config.optimization.use_mmap = false; // Field doesn't exist in current version
        }

        // Validate and optimize configuration before initialization
        // Skip optimization for test configurations (parallel_workers=1 and enable_metrics=false)
        let skip_optimization =
            config.optimization.parallel_workers == 1 && !config.optimization.enable_metrics;
        let validation = if skip_optimization {
            debug!("Skipping config optimization for test mode");
            crate::config_validator::ConfigValidator::validate_config(&config)
        } else {
            // crate::config_validator::ConfigValidator::optimize_config(&mut config)
            crate::config_validator::ConfigValidator::validate_config(&config) // Use validate instead
        };

        if !validation.is_valid {
            for error in &validation.errors {
                tracing::error!("Configuration error: {}", error);
            }
            return Err(crate::error::FcmError::Config(
                crate::error::ConfigError::ValidationFailed {
                    message: "Invalid optimization configuration".to_string(),
                },
            ));
        }

        // Log configuration warnings and recommendations
        for warning in &validation.warnings {
            warn!("Configuration warning: {}", warning);
        }

        for recommendation in &validation.recommendations {
            info!("Configuration recommendation: {}", recommendation);
        }

        // Initialize unified storage system
        let storage = Arc::new(
            UnifiedStorage::new_with_durability(
                config.storage.clone(),
                config.optimization.durable_writes,
            )
            .await?,
        );

        // Initialize registry client. All registry clients (concrete
        // `RegistryClient` and every sub-client in the federated chain)
        // share a single `reqwest::Client` so they share a single hyper
        // connection pool — TCP/TLS handshakes are amortised across
        // requests to the same registry host.
        #[cfg(feature = "http")]
        let (registry_client, registry_chain) = {
            let expanded_storage = config.get_expanded_storage_config();
            let http = registry::build_default_http_client(config.registry.timeout)?;
            let registry_client = registry::RegistryClient::new_with_client(
                &config.registry,
                expanded_storage.cache_dir.clone(),
                http.clone(),
            )
            .await?;

            // When `extra` registries are configured (non-NPM protocols), build
            // a federated chain alongside the concrete client. The chain is
            // consulted first; the legacy client is the fall-through.
            let registry_chain = if !config.registry.extra.is_empty() {
                let chain_dir = expanded_storage.cache_dir.join("registry_chain");
                match crate::registry_clients::RedundantRegistryClient::from_config_with_client(
                    &config.registry,
                    chain_dir,
                    http.clone(),
                )
                .await
                {
                    Ok(c) => Some(Arc::new(c)),
                    Err(e) => {
                        warn!(
                            "Failed to build federated registry chain, falling back to single-client: {e}"
                        );
                        None
                    }
                }
            } else {
                None
            };

            (Some(registry_client), registry_chain)
        };

        // Initialize resolver with unified storage (using trait object)
        let resolver = CanonicalResolver::new(storage.search_storage()).await;

        // Initialize search engine with unified storage (using trait object)
        let search_engine = Arc::new(SearchEngine::new(storage.search_storage()));

        // Initialize optimization components based on config
        let change_detector = Arc::new(PackageChangeDetector::new());

        // Initialize performance monitor
        let perf_config = PerformanceConfig {
            enable_metrics: config.optimization.enable_metrics,
            metrics_interval: std::time::Duration::from_secs(30),
            max_samples: 1000,
            enable_detailed_logging: config.optimization.enable_metrics,
        };
        let performance_monitor = Arc::new(PerformanceMonitor::new(perf_config));

        debug!("FHIR Canonical Manager initialized successfully with optimized configuration");

        Ok(Self {
            config,
            storage,
            #[cfg(feature = "http")]
            registry_client,
            #[cfg(feature = "http")]
            registry_chain,
            registry_dyn: None,
            pkg_store_dyn: None,
            resolver,
            search_engine,
            change_detector,
            performance_monitor,
            linker_cache: parking_lot::Mutex::new(std::collections::HashMap::new()),
        })
    }

    /// Simple alias for end-user clarity
    ///
    /// **Requires the `sqlite` feature to be enabled.**
    #[cfg(feature = "sqlite")]
    pub async fn new_simple(config: FcmConfig) -> Result<Self> {
        Self::new(config).await
    }

    /// Create a new CanonicalManager with default configuration and SQLite storage
    ///
    /// **Requires the `sqlite` feature to be enabled.**
    ///
    /// This is a convenience method for users who want to get started quickly without
    /// needing to configure anything. It uses:
    /// - Default registry URL (<https://packages.fhir.org>) with `packages2.fhir.org` fallback
    /// - Default storage paths (~/.maki/cache, ~/.maki/packages, ~/.maki/index)
    /// - SQLite storage backend
    ///
    /// For custom configuration or custom storage backends (without sqlite feature),
    /// use [`CanonicalManager::new_with_components`].
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use octofhir_canonical_core::CanonicalManager;
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// // Create a manager with default configuration
    /// let manager = CanonicalManager::with_default_config().await?;
    ///
    /// // Now you can use it immediately
    /// manager.install_package("hl7.fhir.r4.core", "4.0.1").await?;
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "sqlite")]
    pub async fn with_default_config() -> Result<Self> {
        Self::new(FcmConfig::default()).await
    }

    /// Advanced constructor using trait-based components
    ///
    /// **Available without any feature flags.**
    ///
    /// This method allows you to create a CanonicalManager with custom storage backends
    /// that implement the [`crate::traits::PackageStore`] and [`crate::traits::SearchStorage`] traits.
    /// This is useful when integrating with FHIR servers or applications that use different
    /// storage backends (PostgreSQL, custom databases, etc.).
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// # use octofhir_canonical_core::{CanonicalManager, FcmConfig};
    /// # use std::sync::Arc;
    /// // Assuming you have custom storage implementations
    /// let package_store = Arc::new(MyPostgresPackageStore::new());
    /// let registry = Arc::new(MyCustomRegistry::new());
    /// let search_storage = Arc::new(MyPostgresSearchStorage::new());
    ///
    /// let manager = CanonicalManager::new_with_components(
    ///     FcmConfig::default(),
    ///     package_store,
    ///     registry,
    ///     search_storage,
    /// ).await?;
    /// ```
    pub async fn new_with_components(
        config: FcmConfig,
        package_store: Arc<dyn crate::traits::PackageStore + Send + Sync>,
        registry: Arc<dyn crate::traits::AsyncRegistry + Send + Sync>,
        search_storage: Arc<dyn crate::traits::SearchStorage + Send + Sync>,
    ) -> Result<Self> {
        // Reuse config optimization/validation
        let skip_optimization =
            config.optimization.parallel_workers == 1 && !config.optimization.enable_metrics;
        let validation = if skip_optimization {
            crate::config_validator::ConfigValidator::validate_config(&config)
        } else {
            // crate::config_validator::ConfigValidator::optimize_config(&mut config)
            crate::config_validator::ConfigValidator::validate_config(&config) // Use validate instead
        };
        if !validation.is_valid {
            return Err(crate::error::FcmError::Config(
                crate::error::ConfigError::ValidationFailed {
                    message: "Invalid optimization configuration".to_string(),
                },
            ));
        }

        // Build UnifiedStorage using the provided custom storage backends
        let storage = Arc::new(UnifiedStorage::new_with_custom_storage(
            Arc::clone(&package_store),
            Arc::clone(&search_storage),
        ));

        // Resolver/Search backed by provided search_storage (SqliteStorage)
        let resolver = CanonicalResolver::new(Arc::clone(&search_storage)).await;
        let search_engine = Arc::new(SearchEngine::new(Arc::clone(&search_storage)));

        // Optimization components
        let change_detector = Arc::new(PackageChangeDetector::new());

        let perf_config = PerformanceConfig {
            enable_metrics: config.optimization.enable_metrics,
            metrics_interval: std::time::Duration::from_secs(30),
            max_samples: 1000,
            enable_detailed_logging: config.optimization.enable_metrics,
        };
        let performance_monitor = Arc::new(PerformanceMonitor::new(perf_config));

        Ok(Self {
            config,
            storage,
            #[cfg(feature = "http")]
            registry_client: None,
            #[cfg(feature = "http")]
            registry_chain: None,
            registry_dyn: Some(registry),
            pkg_store_dyn: Some(package_store),
            resolver,
            search_engine,
            change_detector,
            performance_monitor,
            linker_cache: parking_lot::Mutex::new(std::collections::HashMap::new()),
        })
    }

    // Helper: registry download via federated chain, AsyncRegistry trait,
    // or the legacy concrete client — in that order.
    async fn registry_download(&self, spec: &PackageSpec) -> Result<registry::PackageDownload> {
        self.registry_download_with_progress(spec, None).await
    }

    async fn registry_download_with_progress(
        &self,
        spec: &PackageSpec,
        progress: Option<&dyn registry::DownloadProgress>,
    ) -> Result<registry::PackageDownload> {
        #[cfg(feature = "http")]
        if let Some(chain) = &self.registry_chain {
            use crate::registry_clients::FhirRegistryClient;
            return chain.download(spec, progress).await;
        }
        if let Some(r) = &self.registry_dyn {
            // The `AsyncRegistry` trait predates the streaming-progress
            // hook. Trait-based custom registries don't see progress
            // callbacks; the concrete + chain paths still do.
            return r.download_package(spec).await;
        }
        #[cfg(feature = "http")]
        if let Some(client) = &self.registry_client {
            return client.download_package_with_progress(spec, progress).await;
        }
        let _ = progress;
        Err(Self::registry_unavailable())
    }

    /// Build a `PackageExtractor` honouring the
    /// `storage.fhir_cache_compat` flag. When the compat shim is off,
    /// the extractor skips writing resource JSON files to disk and
    /// hands their bytes back via `ExtractedPackage.raw_bytes`.
    fn build_extractor(&self, base_dir: std::path::PathBuf) -> crate::package::PackageExtractor {
        if self.config.storage.fhir_cache_compat {
            crate::package::PackageExtractor::new(base_dir)
        } else {
            crate::package::PackageExtractor::new_in_memory(base_dir)
        }
    }

    /// Point-existence check via the active store. O(1) on SQLite; default
    /// falls back to `list_packages` for downstream `PackageStore` impls
    /// that have not overridden `has_package`.
    async fn has_package_via_store(&self, name: &str, version: &str) -> Result<bool> {
        if let Some(s) = &self.pkg_store_dyn {
            s.has_package(name, version).await
        } else {
            self.storage.has_package(name, version).await
        }
    }

    // Helper: add package via trait or unified storage
    async fn add_package_via_store(&self, pkg: &package::ExtractedPackage) -> Result<()> {
        let added = if let Some(s) = &self.pkg_store_dyn {
            s.add_package(pkg).await
        } else {
            self.storage.add_package(pkg).await
        };
        self.invalidate_indexes();
        added
    }

    /// Record install provenance — registry source, integrity hash,
    /// dependency set — after a successful `add_package`.
    ///
    /// Best-effort: errors are logged and swallowed so a recoverable
    /// metadata-write failure never blocks an otherwise-successful
    /// install. The lockfile generator falls back to placeholders for
    /// any package without provenance.
    ///
    /// **Backend boundary:** only the bundled SQLite backend persists
    /// provenance. When `pkg_store_dyn` is set (custom Postgres-backed
    /// stores), this is a no-op — the trait is intentionally frozen and
    /// must not gain a `record_provenance` method. See
    /// `src/traits.rs` for the stability contract.
    #[cfg_attr(not(feature = "sqlite"), allow(unused_variables))]
    async fn record_provenance_after_install(
        &self,
        spec: &PackageSpec,
        download: &registry::PackageDownload,
    ) {
        // Only the bundled SQLite backend tracks provenance. Custom
        // backends (Postgres etc.) opt out by setting `pkg_store_dyn`,
        // and consumers building without the `sqlite` feature have no
        // provenance store at all (record_provenance_after_install
        // becomes a `populate_fhir_cache_for_package`-only stub).
        if self.pkg_store_dyn.is_some() {
            #[cfg(feature = "sqlite")]
            return;
        }
        #[cfg(feature = "sqlite")]
        self.write_sqlite_provenance(spec, download).await;

        if self.config.storage.fhir_cache_compat
            && let Err(e) = self
                .populate_fhir_cache_for_package(&spec.name, &spec.version)
                .await
        {
            warn!(
                "FHIR cache populate failed for {}@{}: {e}",
                spec.name, spec.version
            );
        }
    }

    /// SQLite-only provenance write helper. Extracted so the parent
    /// function can compile without the `sqlite` feature (custom
    /// Postgres backends used via `new_with_components`).
    #[cfg(feature = "sqlite")]
    async fn write_sqlite_provenance(
        &self,
        spec: &PackageSpec,
        download: &registry::PackageDownload,
    ) {
        // Hash tarball bytes from the cached file. SHA-512 SRI and
        // blake3 are computed from the same in-memory buffer so the
        // lockfile entry and the `tarballs` row stay in sync. Hashing
        // runs on a blocking worker so a multi-hundred-MB tarball
        // doesn't park a tokio thread.
        let bytes = match tokio::fs::read(&download.file_path).await {
            Ok(b) => b,
            Err(e) => {
                debug!(
                    "Skipping provenance for {}@{}: tarball read failed at {}: {e}",
                    spec.name,
                    spec.version,
                    download.file_path.display()
                );
                return;
            }
        };
        let tarball_size = bytes.len() as u64;
        let (integrity, blake3_hex) = match tokio::task::spawn_blocking(move || {
            let integrity = store::Lockfile::compute_integrity(&bytes);
            let blake3_hex = blake3::hash(&bytes).to_hex().to_string();
            (integrity, blake3_hex)
        })
        .await
        {
            Ok(v) => v,
            Err(e) => {
                debug!(
                    "Skipping provenance for {}@{}: hash worker panicked: {e}",
                    spec.name, spec.version
                );
                return;
            }
        };

        // Resolved URL: best-effort guess from the configured primary
        // registry. The orchestrator may have served the bytes from a
        // fallback; threading that through requires plumbing the actual
        // registry URL out of `RegistryClient` (P2 follow-up). For now
        // record the configured primary so the lockfile is still
        // human-meaningful.
        let resolved_url = format!(
            "{}/{}/{}",
            self.config.registry.url.trim_end_matches('/'),
            spec.name,
            spec.version
        );

        let deps: Vec<String> = download
            .metadata
            .dependencies
            .iter()
            .map(|(n, v)| format!("{n}@{v}"))
            .collect();

        let fhir_version = if download.metadata.fhir_version.is_empty()
            || download.metadata.fhir_version == "unknown"
        {
            None
        } else {
            Some(download.metadata.fhir_version.as_str())
        };

        let Some(sqlite) = self.storage.sqlite_backend() else {
            // Custom backend (Postgres etc.); the trait doesn't expose
            // provenance and we don't pretend it does. Lockfile entries
            // for these packages stay placeholder until the consumer
            // ships their own provenance integration.
            return;
        };
        if let Err(e) = sqlite
            .record_install_provenance(
                &spec.name,
                &spec.version,
                &self.config.registry.url,
                &resolved_url,
                &integrity,
                None,
                fhir_version,
                &deps,
            )
            .await
        {
            warn!(
                "Provenance write failed for {}@{}: {e}",
                spec.name, spec.version
            );
        }

        // Tarball metadata is keyed by `(name, version)` so
        // `store verify` / `store gc` can locate the local CAS file
        // without joining `package_provenance`.
        if let Err(e) = sqlite
            .record_tarball(
                &spec.name,
                &spec.version,
                &blake3_hex,
                tarball_size,
                Some(&integrity),
                None,
                Some(&self.config.registry.url),
            )
            .await
        {
            warn!(
                "Tarball metadata write failed for {}@{}: {e}",
                spec.name, spec.version
            );
        }
    }

    /// Mirror a single installed package into `~/.fhir/packages/`.
    /// Called from the install pipeline when
    /// `config.storage.fhir_cache_compat` is on; no-ops when `HOME`
    /// is unset.
    async fn populate_fhir_cache_for_package(&self, name: &str, version: &str) -> Result<()> {
        let Some(target) = store::default_fhir_cache_root() else {
            debug!("HOME unset; skipping ~/.fhir/packages mirror for {name}@{version}");
            return Ok(());
        };
        tokio::fs::create_dir_all(&target).await?;
        let source = self.package_dir(name, version).await?;
        let linker = self.linker_for(&source, &target).await?;
        store::populate_fhir_cache(&target, name, version, &source, &linker).await?;
        Ok(())
    }

    fn find_local_package(&self, name: &str, version: &str) -> Option<&config::LocalPackageSpec> {
        self.config
            .local_packages
            .iter()
            .find(|p| p.name == name && p.version == version)
    }

    /// Install a FHIR package by name and version
    /// Enhanced with optimization components for faster installation
    #[tracing::instrument(name = "manager.install_package", skip(self), fields(pkg = %name, ver = %version))]
    pub async fn install_package(&self, name: &str, version: &str) -> Result<()> {
        // Check if we should use simplified installation for testing
        if self.config.optimization.parallel_workers == 1
            && !self.config.optimization.enable_metrics
        {
            debug!("Using simplified installation for testing mode");
            return self.install_package_simple(name, version).await;
        }

        let spec = PackageSpec {
            name: name.to_string(),
            version: version.to_string(),
            priority: 1,
            url: None,
        };

        // Parallel-workers path: resolve the full dep tree, download in
        // parallel, extract in parallel, batch-insert. Locally-overridden
        // specs are split out and installed sequentially from disk.
        // `install_packages_parallel` now records provenance per-package
        // and honours `find_local_package` overrides, so it's a drop-in
        // replacement for the sequential batch path here.
        self.install_packages_parallel(vec![spec]).await?;

        // Refresh fcm.lock if a project root contains one. Mirrors the
        // behaviour of `install_packages_batch_with_options`.
        if let Some(root) = std::env::current_dir()
            .ok()
            .filter(|r| r.join(store::Lockfile::FILE_NAME).exists())
            && let Err(e) = self.write_lockfile(&root).await
        {
            warn!("Failed to refresh fcm.lock: {e}");
        }
        Ok(())
    }

    /// Install a FHIR package with progress callback for real-time updates.
    ///
    /// This method provides detailed progress events during package installation,
    /// including dependency resolution, download progress, extraction, and indexing.
    /// It's designed for use with SSE or WebSocket streaming to provide real-time
    /// feedback to web clients.
    ///
    /// # Arguments
    ///
    /// * `name` - Package name (e.g., "hl7.fhir.us.core")
    /// * `version` - Package version (e.g., "6.1.0")
    /// * `callback` - Progress callback to receive installation events
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::{CanonicalManager, FcmConfig, ChannelCallback};
    /// # async fn example(manager: &CanonicalManager) -> Result<(), Box<dyn std::error::Error>> {
    /// use std::sync::Arc;
    ///
    /// let (callback, mut receiver) = ChannelCallback::new();
    ///
    /// // Spawn task to handle events
    /// tokio::spawn(async move {
    ///     while let Some(event) = receiver.recv().await {
    ///         println!("Progress: {:?}", event);
    ///     }
    /// });
    ///
    /// // Install with progress
    /// manager.install_package_with_callback(
    ///     "hl7.fhir.us.core",
    ///     "6.1.0",
    ///     Arc::new(callback),
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[tracing::instrument(name = "manager.install_package_with_callback", skip(self, callback), fields(pkg = %name, ver = %version))]
    pub async fn install_package_with_callback(
        &self,
        name: &str,
        version: &str,
        callback: std::sync::Arc<dyn crate::progress::InstallProgressCallback>,
    ) -> Result<()> {
        use crate::progress::{InstallEvent, InstallProgressContext};

        let mut ctx = InstallProgressContext::new(callback);
        let mut installed = HashSet::new();
        let mut to_install = Vec::new();

        // Phase 1: Resolve dependencies
        ctx.resolving_dependencies(name, version);

        // Collect all packages to install (recursively)
        self.collect_packages_to_install(name, version, &mut to_install, &mut installed)
            .await?;

        if to_install.is_empty() {
            // Already installed
            ctx.skipped(name, version, "already installed");
            ctx.emit(InstallEvent::Completed {
                total_installed: 0,
                total_resources: 0,
                duration_ms: 0,
            });
            return Ok(());
        }

        let package_names: Vec<String> = to_install
            .iter()
            .map(|(n, v)| format!("{}@{}", n, v))
            .collect();
        ctx.dependencies_resolved(package_names);
        ctx.started(to_install.len());

        // Reset installed set for actual installation tracking
        installed.clear();

        // Phase 2: Install each package with progress
        for (pkg_name, pkg_version) in to_install {
            self.install_single_package_with_progress(
                &pkg_name,
                &pkg_version,
                &mut ctx,
                &mut installed,
            )
            .await?;
        }

        ctx.completed();
        Ok(())
    }

    /// Collect all packages that need to be installed (including dependencies).
    fn collect_packages_to_install<'a>(
        &'a self,
        name: &'a str,
        version: &'a str,
        to_install: &'a mut Vec<(String, String)>,
        visited: &'a mut HashSet<String>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let package_key = format!("{name}@{version}");

            if visited.contains(&package_key) {
                return Ok(());
            }
            visited.insert(package_key.clone());

            // Check if already installed
            if self.has_package_via_store(name, version).await? {
                return Ok(());
            }

            // Prefer local package manifest when one is configured for
            // this (name, version): its dependency set may differ from
            // the registry-published version, and the install path uses
            // the local files anyway.
            let deps: HashMap<String, String> =
                if let Some(local_spec) = self.find_local_package(name, version) {
                    let manifest_path = local_spec.path.join("package.json");
                    let manifest_content = fs::read_to_string(&manifest_path).await.map_err(|e| {
                    FcmError::Package(crate::error::PackageError::ExtractionFailed {
                        message: format!(
                            "Failed to read manifest for local package {name}@{version}: {e}"
                        ),
                    })
                })?;
                    let manifest: PackageManifest = serde_json::from_str(&manifest_content)
                        .map_err(|e| {
                            FcmError::Package(crate::error::PackageError::ExtractionFailed {
                                message: format!(
                                    "Invalid manifest for local package {name}@{version}: {e}"
                                ),
                            })
                        })?;
                    manifest.dependencies
                } else {
                    self.registry_metadata(name, version).await?.dependencies
                };

            // Recursively collect dependencies first
            for (dep_name, dep_version) in &deps {
                self.collect_packages_to_install(dep_name, dep_version, to_install, visited)
                    .await?;
            }

            // Add this package after dependencies
            to_install.push((name.to_string(), version.to_string()));

            Ok(())
        })
    }

    /// Install a single package with progress tracking.
    async fn install_single_package_with_progress(
        &self,
        name: &str,
        version: &str,
        ctx: &mut crate::progress::InstallProgressContext,
        installed: &mut HashSet<String>,
    ) -> Result<()> {
        let package_key = format!("{name}@{version}");

        if installed.contains(&package_key) {
            return Ok(());
        }

        // Check if already in storage
        if self.has_package_via_store(name, version).await? {
            ctx.skipped(name, version, "already installed");
            installed.insert(package_key);
            return Ok(());
        }

        let spec = PackageSpec {
            name: name.to_string(),
            version: version.to_string(),
            priority: 1,
            url: None,
        };

        // Download with progress
        ctx.download_started(name, version, None);

        // Create a progress bridge for download
        let progress_bridge = DownloadProgressBridge {
            name: name.to_string(),
            version: version.to_string(),
            ctx_callback: ctx.callback.clone(),
        };

        let download = self
            .registry_download_with_progress(&spec, Some(&progress_bridge))
            .await
            .inspect_err(|e| {
                ctx.error(Some(name), Some(version), &e.to_string());
            })?;

        ctx.download_completed(name, version);

        // Extract
        ctx.extracting(name, version);
        let extractor = self.build_extractor(self.config.storage.cache_dir.clone());
        let extracted = extractor.extract_package(download).await.inspect_err(|e| {
            ctx.error(Some(name), Some(version), &e.to_string());
        })?;

        let resource_count = extracted.resources.len();
        ctx.extracted(name, version, resource_count);

        // Move to packages directory
        let package_dir = self
            .config
            .storage
            .packages_dir
            .join(format!("{name}-{version}"));
        if package_dir.exists() {
            fs::remove_dir_all(&package_dir).await?;
        }
        fs::rename(&extracted.extraction_path, &package_dir).await?;

        // Update file paths
        let mut updated_extracted = extracted;
        for resource in &mut updated_extracted.resources {
            if let Ok(relative_path) = resource
                .file_path
                .strip_prefix(&updated_extracted.extraction_path)
            {
                resource.file_path = package_dir.join(relative_path);
            }
        }
        let old_root = updated_extracted.extraction_path.clone();
        updated_extracted.raw_bytes = updated_extracted
            .raw_bytes
            .into_iter()
            .filter_map(|(p, b)| {
                let rel = p.strip_prefix(&old_root).ok()?;
                Some((package_dir.join(rel), b))
            })
            .collect();
        updated_extracted.extraction_path = package_dir;

        // Store in database
        ctx.storing(name, version);
        if let Err(e) = self.add_package_via_store(&updated_extracted).await {
            match &e {
                crate::error::FcmError::Storage(
                    crate::error::StorageError::PackageAlreadyExists { .. },
                ) => {
                    // Already exists, that's fine
                }
                _ => {
                    ctx.error(Some(name), Some(version), &e.to_string());
                    return Err(e);
                }
            }
        }

        ctx.package_installed(name, version, resource_count);
        installed.insert(package_key);

        Ok(())
    }

    /// Install multiple FHIR packages in batch, rebuilding index only once
    /// This is much more efficient than calling install_package() multiple times
    pub async fn install_packages_batch(&self, packages: Vec<PackageSpec>) -> Result<()> {
        self.install_packages_batch_with_options(packages, InstallOptions::default())
            .await
    }

    /// Install multiple FHIR packages with explicit options.
    ///
    /// With `InstallOptions::default()` this matches the legacy
    /// [`Self::install_packages_batch`]: any pre-existing `fcm.lock` in the
    /// working directory is refreshed in place after install.
    ///
    /// With `frozen_lockfile = true` (pnpm semantics):
    /// 1. an on-disk `fcm.lock` MUST exist under `project_root`
    ///    (defaults to `cwd`); absence is a hard error;
    /// 2. the lockfile is never mutated;
    /// 3. after install, the in-memory lockfile is compared against the
    ///    on-disk one — any drift in
    ///    `(name, version, integrity, dependencies, resolved)` returns
    ///    [`error::StorageError::LockfileDrift`].
    #[tracing::instrument(
        name = "manager.install_packages_batch_with_options",
        skip(self, opts),
        fields(count = %packages.len(), frozen = %opts.frozen_lockfile)
    )]
    pub async fn install_packages_batch_with_options(
        &self,
        packages: Vec<PackageSpec>,
        opts: InstallOptions,
    ) -> Result<()> {
        let tracker = self
            .performance_monitor
            .start_operation("install_packages_batch");
        let mut installed = HashSet::new();

        let project_root: Option<std::path::PathBuf> = opts
            .project_root
            .clone()
            .or_else(|| std::env::current_dir().ok());

        if opts.frozen_lockfile {
            let root = project_root.as_ref().ok_or_else(|| {
                FcmError::Storage(crate::error::StorageError::LockfileDrift {
                    details:
                        "--frozen-lockfile requires a project root, but cwd could not be resolved"
                            .to_string(),
                })
            })?;
            if !root.join(store::Lockfile::FILE_NAME).exists() {
                return Err(FcmError::Storage(
                    crate::error::StorageError::LockfileDrift {
                        details: format!(
                            "{} not found in {} — --frozen-lockfile requires a committed lockfile",
                            store::Lockfile::FILE_NAME,
                            root.display()
                        ),
                    },
                ));
            }
        }

        info!("Installing {} packages in batch mode", packages.len());

        for spec in &packages {
            debug!("Installing package: {}@{}", spec.name, spec.version);
            self.install_package_no_rebuild(spec, &mut installed)
                .await?;
        }

        debug!("All packages installed (SQLite auto-indexed)");

        if let Some(root) = project_root.as_ref()
            && opts.frozen_lockfile
        {
            self.assert_lockfile_unchanged(root).await?;
        } else if let Some(root) = project_root.as_ref()
            && root.join(store::Lockfile::FILE_NAME).exists()
        {
            if let Err(e) = self.write_lockfile(root).await {
                warn!("Failed to refresh fcm.lock: {e}");
            } else {
                debug!("fcm.lock refreshed at {}", root.display());
            }
        }

        let total_duration = tracker.finish();

        self.performance_monitor
            .record_package_operation(PackageOperationType::Install, total_duration)
            .await;

        info!(
            "Batch installation completed: {} packages in {:?}",
            installed.len(),
            total_duration
        );

        Ok(())
    }

    /// Install multiple packages using parallel pipeline for maximum performance.
    ///
    /// This method implements a three-stage parallel pipeline:
    /// 1. **Parallel Downloads**: Downloads multiple packages concurrently (8 concurrent)
    /// 2. **Parallel Extraction**: Extracts packages using all CPU cores
    /// 3. **Batch Indexing**: Indexes all packages in a single database transaction
    ///
    /// This approach provides significant performance improvements over sequential installation:
    /// - Download: 6-7x faster through concurrency
    /// - Extraction: 7x faster through CPU parallelism
    /// - Indexing: 3.6x faster through batch operations
    ///
    /// # Arguments
    ///
    /// * `packages` - Vector of package specifications to install
    ///
    /// # Returns
    ///
    /// * `Ok(())` - All packages installed successfully
    /// * `Err` - If any stage fails
    ///
    /// # Performance
    ///
    /// Expected total time for 70+ packages: 240s → 30-60s (4-8x improvement)
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::{CanonicalManager, FcmConfig, PackageSpec};
    /// # async fn example(manager: &CanonicalManager) -> Result<(), Box<dyn std::error::Error>> {
    /// let packages = vec![
    ///     PackageSpec {
    ///         name: "hl7.fhir.r4.core".to_string(),
    ///         version: "4.0.1".to_string(),
    ///         priority: 1,
    ///         url: None,
    ///     },
    ///     PackageSpec {
    ///         name: "hl7.fhir.us.core".to_string(),
    ///         version: "6.1.0".to_string(),
    ///         priority: 2,
    ///         url: None,
    ///     },
    /// ];
    ///
    /// manager.install_packages_parallel(packages).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[tracing::instrument(name = "manager.install_packages_parallel", skip(self), fields(count = %packages.len()))]
    pub async fn install_packages_parallel(&self, packages: Vec<PackageSpec>) -> Result<()> {
        info!(
            "Starting parallel installation of {} packages (will resolve dependencies)",
            packages.len()
        );
        let overall_start = std::time::Instant::now();

        let tracker = self
            .performance_monitor
            .start_operation("install_packages_parallel");

        // Stage 0: Resolve all dependencies for each input package
        info!(
            "Stage 0/3: Resolving dependencies for {} packages",
            packages.len()
        );
        let resolve_start = std::time::Instant::now();

        let mut all_packages: Vec<(String, String)> = Vec::new();
        let mut visited = HashSet::new();

        for spec in &packages {
            if spec.url.is_some() {
                // URL-pinned package: no registry metadata to walk. Treat as
                // a leaf and skip dependency resolution. Callers that need
                // deps for a URL package must pass them explicitly.
                let key = format!("{}@{}", spec.name, spec.version);
                if visited.insert(key) {
                    all_packages.push((spec.name.clone(), spec.version.clone()));
                }
                continue;
            }
            self.collect_packages_to_install(
                &spec.name,
                &spec.version,
                &mut all_packages,
                &mut visited,
            )
            .await?;
        }

        // Convert to PackageSpec, preserving priority and URL from original specs where applicable
        let original_specs_map: std::collections::HashMap<String, &PackageSpec> = packages
            .iter()
            .map(|p| (format!("{}@{}", p.name, p.version), p))
            .collect();

        let all_specs: Vec<PackageSpec> = all_packages
            .into_iter()
            .map(|(name, version)| {
                let key = format!("{}@{}", name, version);
                if let Some(original) = original_specs_map.get(&key) {
                    // Preserve original spec with URL
                    (*original).clone()
                } else {
                    // Dependency - no URL
                    PackageSpec {
                        name,
                        version,
                        priority: 1,
                        url: None,
                    }
                }
            })
            .collect();

        let resolve_duration = resolve_start.elapsed();
        info!(
            "Stage 0/3 completed: Resolved {} total packages (including dependencies) in {:?}",
            all_specs.len(),
            resolve_duration
        );

        if all_specs.is_empty() {
            info!("All packages already installed, nothing to do");
            tracker.finish();
            return Ok(());
        }

        // Partition: locally-overridden specs install from disk
        // (load_from_directory); the rest go through the parallel
        // download → extract → batch-store pipeline.
        let (local_specs, remote_specs): (Vec<PackageSpec>, Vec<PackageSpec>) = all_specs
            .into_iter()
            .partition(|s| self.find_local_package(&s.name, &s.version).is_some());

        if !local_specs.is_empty() {
            info!(
                "Installing {} local package(s) from disk",
                local_specs.len()
            );
            for spec in &local_specs {
                let Some(local) = self.find_local_package(&spec.name, &spec.version) else {
                    continue;
                };
                let key = format!("{}@{}", spec.name, spec.version);
                self.load_from_directory(&local.path, Some(&key)).await?;
            }
        }

        if remote_specs.is_empty() {
            info!("All remaining work was local; nothing to download");
            tracker.finish();
            return Ok(());
        }

        // Stage 1+2: Streaming download → extract pipeline. Each task
        // downloads, then extracts, in sequence — but many tasks run
        // concurrently, so download N+1 happens while extract N is in
        // flight. This is the pnpm-on-Rust trick: stages overlap
        // instead of full-barrier between them.
        //
        // Concurrency bound: max(parallel_downloads, parallel_workers).
        // Downloads are I/O-bound (network), extraction is CPU-bound
        // (gzip + tar + JSON parse via spawn_blocking). We size to the
        // larger of the two so neither stage starves.
        let parallel = self
            .config
            .registry
            .parallel_downloads
            .max(self.config.optimization.parallel_workers)
            .max(1);
        info!(
            "Pipeline (download → extract) over {} packages with concurrency {}",
            remote_specs.len(),
            parallel
        );
        let pipeline_start = std::time::Instant::now();

        // Resource JSON files only need to be on disk when
        // `populate_fhir_cache` will mirror them into `~/.fhir/packages`.
        // Without that compat shim the SQLite/Postgres backends ingest
        // straight from the in-memory tar bytes — skip the per-file
        // write syscall to save N×fs::write per package.
        let cache_dir = self.config.storage.cache_dir.clone();
        let extractor = Arc::new(if self.config.storage.fhir_cache_compat {
            crate::package::PackageExtractor::new(cache_dir)
        } else {
            crate::package::PackageExtractor::new_in_memory(cache_dir)
        });

        use futures_util::stream::{self, StreamExt};
        let pipeline_results: Vec<Result<(registry::PackageDownload, package::ExtractedPackage)>> =
            stream::iter(remote_specs.into_iter())
                .map(|spec| {
                    let extractor = Arc::clone(&extractor);
                    async move {
                        let download = self.registry_download(&spec).await?;
                        let download_for_provenance = download.clone();
                        let extracted = extractor.extract_package(download).await?;
                        Ok::<_, FcmError>((download_for_provenance, extracted))
                    }
                })
                .buffer_unordered(parallel)
                .collect()
                .await;

        let mut results = Vec::new();
        let mut errors = Vec::new();
        for result in pipeline_results {
            match result {
                Ok(pair) => results.push(pair),
                Err(e) => errors.push(e),
            }
        }

        if !errors.is_empty() {
            warn!(
                "Package pipeline completed with {} failures out of {} packages",
                errors.len(),
                results.len() + errors.len()
            );
            if let Some(first) = errors.into_iter().next() {
                return Err(first);
            }
        }

        let pipeline_duration = pipeline_start.elapsed();
        info!(
            "Pipeline completed: {} packages downloaded+extracted in {:?}",
            results.len(),
            pipeline_duration
        );

        // Stage 3: Batch store in database.
        info!("Stage 3: Storing {} packages in database", results.len());
        let store_start = std::time::Instant::now();

        // Split tuples: extracted goes to the batch insert, downloads
        // are kept for post-insert provenance.
        let (downloads_for_provenance, extracted): (
            Vec<registry::PackageDownload>,
            Vec<package::ExtractedPackage>,
        ) = results.into_iter().unzip();

        let extracted_keys: HashSet<(String, String)> = extracted
            .iter()
            .map(|p| (p.name.clone(), p.version.clone()))
            .collect();
        let extracted_count = extracted.len();

        let added = self.storage.add_packages_batch(extracted).await;
        self.invalidate_indexes();
        added?;

        // Record provenance per-package. Best-effort: a failed provenance
        // write must not roll back a successful batch install. The sequential
        // install path treats provenance the same way (see
        // `record_provenance_after_install`).
        for download in downloads_for_provenance {
            let key = (download.spec.name.clone(), download.spec.version.clone());
            if !extracted_keys.contains(&key) {
                continue;
            }
            let spec = download.spec.clone();
            self.record_provenance_after_install(&spec, &download).await;
        }

        let store_duration = store_start.elapsed();
        info!(
            "Stage 3/3 completed: Stored {} packages in {:?}",
            extracted_count, store_duration
        );

        // Complete
        let total_duration = tracker.finish();
        let overall_duration = overall_start.elapsed();

        self.performance_monitor
            .record_package_operation(PackageOperationType::Install, total_duration)
            .await;

        info!(
            "Parallel installation completed: {} packages in {:?} (pipeline: {:?}, store: {:?})",
            extracted_count, overall_duration, pipeline_duration, store_duration
        );

        Ok(())
    }

    /// Install a package without triggering index rebuild
    /// Used internally by batch installation to defer rebuild until all packages are installed
    async fn install_package_no_rebuild(
        &self,
        spec: &PackageSpec,
        installed: &mut HashSet<String>,
    ) -> Result<()> {
        self.install_package_with_dependencies(
            &spec.name,
            &spec.version,
            spec.url.as_deref(),
            installed,
        )
        .await
    }

    /// Acquire the per-`(name, version)` cross-process install lock at
    /// `<cache_dir>/store/locks/<name>@<version>.lock`. Held across
    /// download → extract → `add_package` so two concurrent `fcm install`
    /// processes targeting the same package serialise instead of
    /// double-fetching.
    async fn acquire_install_lock(
        &self,
        name: &str,
        version: &str,
    ) -> Result<store::PackageInstallLock> {
        let paths = store::StorePaths::with_root(self.config.storage.cache_dir.join("store"));
        paths.ensure_dirs().await.map_err(|e| {
            FcmError::Storage(crate::error::StorageError::IoError {
                message: format!("Failed to ensure store dirs for install lock: {e}"),
            })
        })?;
        store::PackageInstallLock::acquire(&paths, name, version).await
    }

    /// Cached `Linker::probe` over `(source_root, target_root)`.
    ///
    /// `Linker::probe` writes a tiny scratch file under each root and
    /// attempts a reflink + hardlink to detect FS capabilities — ~400 µs
    /// on APFS, more on slow disks. Repeated `materialise_packages` /
    /// `populate_fhir_cache_all` invocations between the same root pair
    /// would otherwise re-pay that cost. Cache hit is sub-µs.
    /// The folder of an installed package, `<packages_dir>/<name>-<version>`, with its
    /// files under `package/` as in the published tarball (`package/package.json`, the
    /// resources).
    ///
    /// Installs keep package contents in the content store, not as a folder; the folder is
    /// laid out from the store on first use, linking files where the filesystem allows and
    /// copying otherwise. The files are shared with the store: treat them as read-only.
    ///
    /// Fails when the package is not installed, or with a custom storage backend that keeps
    /// no files.
    pub async fn package_dir(&self, name: &str, version: &str) -> Result<std::path::PathBuf> {
        let folder = self
            .config
            .storage
            .packages_dir
            .join(format!("{name}-{version}"));
        if tokio::fs::try_exists(folder.join("package").join("package.json"))
            .await
            .unwrap_or(false)
        {
            return Ok(folder);
        }
        self.lay_out_package(name, version, &folder).await?;
        Ok(folder)
    }

    /// Lays out the folder of an installed package from the file store.
    #[cfg(feature = "sqlite")]
    async fn lay_out_package(
        &self,
        name: &str,
        version: &str,
        folder: &std::path::Path,
    ) -> Result<()> {
        let storage = self.storage.sqlite_backend().ok_or_else(|| {
            FcmError::Storage(crate::error::StorageError::IoError {
                message: format!("{name}@{version}: the storage backend keeps no package files"),
            })
        })?;
        let files = storage.package_files(name, version).await?.ok_or_else(|| {
            FcmError::Registry(crate::error::RegistryError::PackageNotFound {
                name: name.to_string(),
                version: version.to_string(),
            })
        })?;
        if files.is_empty() {
            return Err(FcmError::Storage(crate::error::StorageError::IoError {
                message: format!("{name}@{version}: no package files in the store"),
            }));
        }

        // Lay the folder out next to its final place, then move it there, so a reader never
        // sees half a package.
        let staging = folder.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
        let blobs = storage.file_cas().paths().blobs();
        let linker = self
            .linker_for(&blobs, &self.config.storage.packages_dir)
            .await?;
        let laid_out = async {
            for (relative, blob) in &files {
                let relative = std::path::Path::new(relative);
                if relative.is_absolute()
                    || relative
                        .components()
                        .any(|c| !matches!(c, std::path::Component::Normal(_)))
                {
                    warn!(
                        "{name}@{version}: skipping file outside the package: {}",
                        relative.display()
                    );
                    continue;
                }
                linker.materialise(blob, &staging.join(relative)).await?;
            }
            // Installs made before the manifest was stored have resources only.
            let manifest = staging.join("package").join("package.json");
            if !tokio::fs::try_exists(&manifest).await.unwrap_or(false) {
                tokio::fs::create_dir_all(staging.join("package")).await?;
                let minimal = serde_json::json!({ "name": name, "version": version });
                tokio::fs::write(&manifest, serde_json::to_vec_pretty(&minimal)?).await?;
            }
            Ok::<_, FcmError>(())
        }
        .await;
        if let Err(e) = laid_out {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            return Err(e);
        }
        if tokio::fs::try_exists(folder).await.unwrap_or(false) {
            // An incomplete folder from an older install, or another process won the race.
            if tokio::fs::try_exists(folder.join("package").join("package.json"))
                .await
                .unwrap_or(false)
            {
                let _ = tokio::fs::remove_dir_all(&staging).await;
                return Ok(());
            }
            tokio::fs::remove_dir_all(folder).await?;
        }
        if let Err(e) = tokio::fs::rename(&staging, folder).await {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            if tokio::fs::try_exists(folder.join("package").join("package.json"))
                .await
                .unwrap_or(false)
            {
                return Ok(());
            }
            return Err(e.into());
        }
        Ok(())
    }

    #[cfg(not(feature = "sqlite"))]
    async fn lay_out_package(
        &self,
        name: &str,
        version: &str,
        _folder: &std::path::Path,
    ) -> Result<()> {
        Err(FcmError::Storage(crate::error::StorageError::IoError {
            message: format!("{name}@{version}: the storage backend keeps no package files"),
        }))
    }

    async fn linker_for(
        &self,
        source: &std::path::Path,
        target: &std::path::Path,
    ) -> Result<store::Linker> {
        let key = (source.to_path_buf(), target.to_path_buf());
        if let Some(linker) = self.linker_cache.lock().get(&key).cloned() {
            return Ok(linker);
        }
        let linker = store::Linker::probe(source, target, store::LinkerMode::Auto)
            .await
            .map_err(|e| {
                FcmError::Storage(crate::error::StorageError::IoError {
                    message: format!("Linker probe failed: {e}"),
                })
            })?;
        self.linker_cache.lock().insert(key, linker.clone());
        Ok(linker)
    }

    /// Simplified package installation for testing (bypasses complex optimizations)
    async fn install_package_simple(&self, name: &str, version: &str) -> Result<()> {
        debug!("Installing package {}@{} in simplified mode", name, version);

        // Use a simple set to track what we've installed to avoid infinite recursion
        let mut installed = std::collections::HashSet::new();
        self.install_package_simple_recursive(name, version, &mut installed)
            .await
    }

    /// Recursive helper for simplified installation with dependency handling
    fn install_package_simple_recursive<'a>(
        &'a self,
        name: &'a str,
        version: &'a str,
        installed: &'a mut std::collections::HashSet<String>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let package_key = format!("{name}@{version}");

            // Skip if already processed
            if installed.contains(&package_key) {
                debug!("Package {} already processed", package_key);
                return Ok(());
            }

            // Check if package already exists in storage
            debug!(
                "Checking if package {} already exists in storage...",
                package_key
            );
            if self.storage.has_package(name, version).await? {
                debug!("Package {} already installed in storage", package_key);
                installed.insert(package_key);
                return Ok(());
            }
            debug!(
                "Package {} not found in storage, proceeding with installation",
                package_key
            );

            if let Some(local_spec) = self.find_local_package(name, version) {
                debug!(
                    "Installing package {} from local directory {}",
                    package_key,
                    local_spec.path.display()
                );

                let manifest_path = local_spec.path.join("package.json");
                let manifest_content = fs::read_to_string(&manifest_path).await.map_err(|e| {
                    FcmError::Package(crate::error::PackageError::ExtractionFailed {
                        message: format!(
                            "Failed to read manifest for local package {}: {}",
                            package_key, e
                        ),
                    })
                })?;

                let manifest: PackageManifest =
                    serde_json::from_str(&manifest_content).map_err(|e| {
                        FcmError::Package(crate::error::PackageError::ExtractionFailed {
                            message: format!(
                                "Invalid manifest for local package {}: {}",
                                package_key, e
                            ),
                        })
                    })?;

                for (dep_name, dep_version) in manifest.dependencies.clone() {
                    debug!(
                        "Installing local dependency for {}: {}@{}",
                        package_key, dep_name, dep_version
                    );
                    self.install_package_simple_recursive(&dep_name, &dep_version, installed)
                        .await?;
                }

                self.load_from_directory(&local_spec.path, Some(&package_key))
                    .await?;

                installed.insert(package_key.clone());
                info!(
                    "Package {} installed successfully from local directory",
                    package_key
                );
                return Ok(());
            }

            let _install_lock = self.acquire_install_lock(name, version).await?;

            // Re-check storage under the cross-process lock — another
            // process may have completed this package while we waited.
            if self.storage.has_package(name, version).await? {
                debug!(
                    "Package installed by another process while waiting for install lock: {}",
                    package_key
                );
                installed.insert(package_key);
                return Ok(());
            }

            let spec = crate::config::PackageSpec {
                name: name.to_string(),
                version: version.to_string(),
                priority: 1,
                url: None,
            };

            // Download package and get metadata (includes dependencies).
            // Routes through `registry_download` so federated chains
            // (`registry_chain`) and trait-based custom registries
            // (`registry_dyn`) take precedence over the legacy concrete
            // client.
            debug!("Downloading package {}...", package_key);
            let download = self.registry_download(&spec).await?;
            let dependencies = download.metadata.dependencies.clone();
            debug!(
                "Package {} downloaded successfully, found {} dependencies",
                package_key,
                dependencies.len()
            );

            // Install dependencies first
            for (dep_name, dep_version) in dependencies {
                debug!("Installing dependency: {}@{}", dep_name, dep_version);
                self.install_package_simple_recursive(&dep_name, &dep_version, installed)
                    .await?;
            }

            debug!("Extracting package {}...", package_key);
            let extractor = self.build_extractor(self.config.storage.packages_dir.clone());
            // Hold a snapshot so provenance can re-read the tarball after
            // extract consumes the original `download`.
            let download_for_provenance = download.clone();
            let extracted = extractor.extract_package(download).await?;
            debug!("Package {} extracted successfully", package_key);

            // Add to storage (simplified - no complex indexing)
            debug!("Adding package {} to storage...", package_key);
            let added = self.storage.add_package(&extracted).await;
            self.invalidate_indexes();
            added?;
            #[cfg(feature = "metrics")]
            {
                metrics::counter!("packages_installed").increment(1);
            }
            debug!("Package {} added to storage successfully", package_key);

            self.record_provenance_after_install(&spec, &download_for_provenance)
                .await;

            installed.insert(package_key.clone());
            info!(
                "Package {} installed successfully (simplified mode)",
                package_key
            );
            Ok(())
        })
    }

    /// Count total packages that will be installed (including dependencies)
    #[cfg(feature = "cli")]
    pub async fn count_packages_to_install(&self, name: &str, version: &str) -> Result<usize> {
        let mut visited = HashSet::new();
        self.count_packages_recursive(name, version, &mut visited)
            .await
    }

    /// Recursively count packages
    #[cfg(feature = "cli")]
    fn count_packages_recursive<'a>(
        &'a self,
        name: &'a str,
        version: &'a str,
        visited: &'a mut HashSet<String>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<usize>> + Send + 'a>> {
        Box::pin(async move {
            let package_key = format!("{name}@{version}");

            if visited.contains(&package_key) {
                return Ok(0);
            }

            visited.insert(package_key);
            let mut total = 1; // Count this package

            // Get dependencies
            let metadata = self.registry_metadata(name, version).await?;

            // Recursively count dependencies
            for (dep_name, dep_version) in metadata.dependencies {
                total += self
                    .count_packages_recursive(&dep_name, &dep_version, visited)
                    .await?;
            }

            Ok(total)
        })
    }

    /// Install a package with progress tracking (CLI feature)
    #[cfg(feature = "cli")]
    pub async fn install_package_with_progress(
        &self,
        name: &str,
        version: &str,
        progress: &mut ProgressContext,
    ) -> Result<()> {
        let spec = PackageSpec {
            name: name.to_string(),
            version: version.to_string(),
            priority: 1,
            url: None,
        };

        self.install_packages_batch_with_progress(vec![spec], progress)
            .await
    }

    /// Install multiple packages in batch with progress tracking (CLI feature)
    #[cfg(feature = "cli")]
    pub async fn install_packages_batch_with_progress(
        &self,
        packages: Vec<PackageSpec>,
        progress: &mut ProgressContext,
    ) -> Result<()> {
        let mut installed = HashSet::new();

        Progress::step(&format!(
            "Installing {} packages in batch mode",
            packages.len()
        ));

        for spec in &packages {
            self.install_package_with_dependencies_and_progress(
                &spec.name,
                &spec.version,
                &mut installed,
                progress,
            )
            .await?;
        }

        // SQLite automatically maintains indexes, no rebuild needed
        Progress::step("Index maintained automatically by SQLite");

        Progress::step(&format!(
            "Batch installation completed: {} packages",
            installed.len()
        ));

        Ok(())
    }

    /// Install a package with recursive dependency resolution
    ///
    /// # Arguments
    /// * `name` - Package name
    /// * `version` - Package version
    /// * `url` - Optional direct download URL (bypasses registry lookup)
    /// * `installed` - Set of already installed packages to avoid cycles
    fn install_package_with_dependencies<'a>(
        &'a self,
        name: &'a str,
        version: &'a str,
        url: Option<&'a str>,
        installed: &'a mut HashSet<String>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let package_key = format!("{name}@{version}");

            // Check if already installed to avoid cycles and duplicates
            if installed.contains(&package_key) {
                debug!("Package already processed: {}", package_key);
                return Ok(());
            }

            // Check if package already exists in storage (trait-aware)
            if self.has_package_via_store(name, version).await? {
                debug!("Package already installed in storage: {}", package_key);
                installed.insert(package_key);
                return Ok(());
            }

            if let Some(local_spec) = self.find_local_package(name, version) {
                debug!(
                    "Installing package {} from local directory {}",
                    package_key,
                    local_spec.path.display()
                );

                let manifest_path = local_spec.path.join("package.json");
                let manifest_content = fs::read_to_string(&manifest_path).await.map_err(|e| {
                    FcmError::Package(crate::error::PackageError::ExtractionFailed {
                        message: format!(
                            "Failed to read manifest for local package {}: {}",
                            package_key, e
                        ),
                    })
                })?;

                let manifest: PackageManifest =
                    serde_json::from_str(&manifest_content).map_err(|e| {
                        FcmError::Package(crate::error::PackageError::ExtractionFailed {
                            message: format!(
                                "Invalid manifest for local package {}: {}",
                                package_key, e
                            ),
                        })
                    })?;

                for (dep_name, dep_version) in manifest.dependencies.clone() {
                    debug!(
                        "Installing local dependency for {}: {}@{}",
                        package_key, dep_name, dep_version
                    );
                    // Dependencies don't have URLs - they come from the registry
                    self.install_package_with_dependencies(
                        &dep_name,
                        &dep_version,
                        None,
                        installed,
                    )
                    .await?;
                }

                self.load_from_directory(&local_spec.path, Some(&package_key))
                    .await?;

                installed.insert(package_key.clone());
                info!(
                    "Package {} installed successfully from local directory",
                    package_key
                );
                return Ok(());
            }

            debug!("Installing package: {}@{} (url: {:?})", name, version, url);

            // Per-(name, version) cross-process install lock. Held until
            // the end of this Box::pin future so download → extract →
            // add_package run uncontested. Recursive dep installs each
            // grab their own lock.
            let _install_lock = self.acquire_install_lock(name, version).await?;

            // Re-check the trait store under the lock: another process
            // may have completed this package while we waited.
            if self.has_package_via_store(name, version).await? {
                debug!(
                    "Package installed by another process while waiting for install lock: {}",
                    package_key
                );
                installed.insert(package_key);
                return Ok(());
            }

            let spec = PackageSpec {
                name: name.to_string(),
                version: version.to_string(),
                priority: 1,
                url: url.map(String::from),
            };

            // Download package and get metadata
            let download = self.registry_download(&spec).await?;
            let dependencies = download.metadata.dependencies.clone();
            // Snapshot download for provenance recording after add_package.
            let download_for_provenance = download.clone();

            // Extract package
            let extractor = self.build_extractor(self.config.storage.cache_dir.clone());
            let extracted = extractor.extract_package(download).await?;

            // Move extracted package to packages directory
            let package_dir = self
                .config
                .storage
                .packages_dir
                .join(format!("{name}-{version}"));
            if package_dir.exists() {
                fs::remove_dir_all(&package_dir).await?;
            }
            fs::rename(&extracted.extraction_path, &package_dir).await?;

            // Update file paths in extracted package to point to new location
            let mut updated_extracted = extracted;
            for resource in &mut updated_extracted.resources {
                // Replace the old extraction path with the new package directory path
                if let Ok(relative_path) = resource
                    .file_path
                    .strip_prefix(&updated_extracted.extraction_path)
                {
                    resource.file_path = package_dir.join(relative_path);
                }
            }
            let old_root = updated_extracted.extraction_path.clone();
            updated_extracted.raw_bytes = updated_extracted
                .raw_bytes
                .into_iter()
                .filter_map(|(p, b)| {
                    let rel = p.strip_prefix(&old_root).ok()?;
                    Some((package_dir.join(rel), b))
                })
                .collect();
            updated_extracted.extraction_path = package_dir.clone();

            // Add package to unified storage
            if let Err(e) = self.add_package_via_store(&updated_extracted).await {
                match &e {
                    crate::error::FcmError::Storage(
                        crate::error::StorageError::PackageAlreadyExists { .. },
                    ) => {
                        info!("Package already exists in storage: {}", package_key);
                    }
                    _ => return Err(e),
                }
            }
            #[cfg(feature = "metrics")]
            {
                metrics::counter!("packages_installed").increment(1);
            }

            self.record_provenance_after_install(&spec, &download_for_provenance)
                .await;

            // Mark as installed
            installed.insert(package_key.clone());

            // Install dependencies recursively
            // Dependencies don't have URLs - they come from the registry
            for (dep_name, dep_version) in dependencies {
                info!("Installing dependency: {}@{}", dep_name, dep_version);
                self.install_package_with_dependencies(&dep_name, &dep_version, None, installed)
                    .await?;
            }

            // Note: Package indexing happens during rebuild_index or explicit index updates
            // Individual packages are indexed when the full index is rebuilt

            info!("Package installed successfully: {}", package_key);
            Ok(())
        })
    }

    /// Install a package with recursive dependency resolution and progress tracking
    #[cfg(feature = "cli")]
    fn install_package_with_dependencies_and_progress<'a>(
        &'a self,
        name: &'a str,
        version: &'a str,
        installed: &'a mut HashSet<String>,
        progress: &'a mut ProgressContext,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let package_key = format!("{name}@{version}");

            // Check if already installed to avoid cycles and duplicates
            if installed.contains(&package_key) {
                info!("Package already processed: {}", package_key);
                return Ok(());
            }

            // Check if package already exists in storage
            if self.storage.has_package(name, version).await? {
                debug!("Package already installed in storage: {}", package_key);
                #[cfg(feature = "cli")]
                Progress::step(&format!("✓ Package already installed: {package_key}"));
                installed.insert(package_key);
                return Ok(());
            }

            if let Some(local_spec) = self.find_local_package(name, version) {
                debug!(
                    "Installing package {} from local directory {}",
                    package_key,
                    local_spec.path.display()
                );
                #[cfg(feature = "cli")]
                Progress::step(&format!("Loading local package {package_key}"));

                let manifest_path = local_spec.path.join("package.json");
                let manifest_content = fs::read_to_string(&manifest_path).await.map_err(|e| {
                    FcmError::Package(crate::error::PackageError::ExtractionFailed {
                        message: format!(
                            "Failed to read manifest for local package {}: {}",
                            package_key, e
                        ),
                    })
                })?;

                let manifest: PackageManifest =
                    serde_json::from_str(&manifest_content).map_err(|e| {
                        FcmError::Package(crate::error::PackageError::ExtractionFailed {
                            message: format!(
                                "Invalid manifest for local package {}: {}",
                                package_key, e
                            ),
                        })
                    })?;

                for (dep_name, dep_version) in manifest.dependencies.clone() {
                    self.install_package_with_dependencies_and_progress(
                        &dep_name,
                        &dep_version,
                        installed,
                        progress,
                    )
                    .await?;
                }

                self.load_from_directory(&local_spec.path, Some(&package_key))
                    .await?;

                installed.insert(package_key.clone());
                #[cfg(feature = "cli")]
                Progress::step(&format!("✓ Installed local package {package_key}"));
                info!(
                    "Package {} installed successfully from local directory",
                    package_key
                );
                return Ok(());
            }

            // Create stream progress for this package
            let stream_progress = progress.create_stream_progress();

            debug!("Installing package: {}@{}", name, version);

            let _install_lock = self.acquire_install_lock(name, version).await?;

            if self.storage.has_package(name, version).await? {
                debug!(
                    "Package installed by another process while waiting for install lock: {}",
                    package_key
                );
                #[cfg(feature = "cli")]
                Progress::step(&format!("✓ Package already installed: {package_key}"));
                installed.insert(package_key);
                return Ok(());
            }

            #[cfg(feature = "cli")]
            Progress::step(&format!("Downloading {package_key}"));

            let spec = PackageSpec {
                name: name.to_string(),
                version: version.to_string(),
                priority: 1,
                url: None,
            };

            // Download package with streaming progress (routed through
            // `registry_download_with_progress` so federated chains and
            // trait registries see the callback too).
            let download = self
                .registry_download_with_progress(&spec, Some(&stream_progress))
                .await?;
            let dependencies = download.metadata.dependencies.clone();

            // Extract package
            #[cfg(feature = "cli")]
            Progress::step(&format!("Extracting {package_key}"));
            let extractor = self.build_extractor(self.config.storage.cache_dir.clone());
            let extracted = extractor.extract_package(download.clone()).await?;

            // Move extracted package to packages directory
            let package_dir = self
                .config
                .storage
                .packages_dir
                .join(format!("{name}-{version}"));
            if package_dir.exists() {
                fs::remove_dir_all(&package_dir).await?;
            }
            fs::rename(&extracted.extraction_path, &package_dir).await?;

            // Update file paths in extracted package to point to new location
            let mut updated_extracted = extracted;
            for resource in &mut updated_extracted.resources {
                // Replace the old extraction path with the new package directory path
                if let Ok(relative_path) = resource
                    .file_path
                    .strip_prefix(&updated_extracted.extraction_path)
                {
                    resource.file_path = package_dir.join(relative_path);
                }
            }
            // Re-key the captured-bytes sidecar after the rename so
            // `build_resource_rows_with_raw` can still look up bytes by
            // the resource's new `file_path`. Without this, in-memory
            // mode would miss the fast path (no disk file to fall back
            // to) and ingest synthetic re-serialised bytes.
            let old_root = updated_extracted.extraction_path.clone();
            updated_extracted.raw_bytes = updated_extracted
                .raw_bytes
                .into_iter()
                .filter_map(|(p, b)| {
                    let rel = p.strip_prefix(&old_root).ok()?;
                    Some((package_dir.join(rel), b))
                })
                .collect();
            updated_extracted.extraction_path = package_dir.clone();

            // Add package to unified storage
            let added = self.storage.add_package(&updated_extracted).await;
            self.invalidate_indexes();
            if let Err(e) = added {
                match &e {
                    crate::error::FcmError::Storage(
                        crate::error::StorageError::PackageAlreadyExists { .. },
                    ) => {
                        info!("Package already exists in storage: {}", package_key);
                    }
                    _ => return Err(e),
                }
            }

            // Keep CLI installs in sync with batch installs, including the
            // optional cross-tool FHIR cache and the source for fcm.lock.
            self.record_provenance_after_install(&spec, &download).await;

            // Mark as installed
            installed.insert(package_key.clone());

            // Update progress
            progress.increment(&format!("Completed {package_key}"));

            // Install dependencies recursively
            for (dep_name, dep_version) in dependencies {
                info!("Installing dependency: {}@{}", dep_name, dep_version);
                self.install_package_with_dependencies_and_progress(
                    &dep_name,
                    &dep_version,
                    installed,
                    progress,
                )
                .await?;
            }

            // Note: Package indexing happens during rebuild_index or explicit index updates
            // Individual packages are indexed when the full index is rebuilt

            info!("Package installed successfully: {}", package_key);
            Ok(())
        })
    }

    /// Resolve a canonical URL to a FHIR resource
    /// Enhanced with optimization components for better performance
    #[tracing::instrument(name = "manager.resolve", skip(self), fields(canonical = %canonical_url))]
    pub async fn resolve(&self, canonical_url: &str) -> Result<resolver::ResolvedResource> {
        let tracker = self.performance_monitor.start_operation("resolve");
        let result = self.resolver.resolve(canonical_url).await;
        let duration = tracker.finish();

        // Record search operation metrics (resolution is a type of search)
        self.performance_monitor
            .record_search_operation(duration, false)
            .await; // TODO: Track cache hits

        // Log performance metrics if enabled
        if self.config.optimization.enable_metrics {
            debug!("URL resolution took {:?} for: {}", duration, canonical_url);
        }

        result
    }

    /// Resolve a canonical URL filtered by FHIR version
    ///
    /// This method resolves a canonical URL to a FHIR resource, filtering by the specified
    /// FHIR version. This is useful when working with projects that use a specific FHIR version
    /// and need to ensure resolved resources match that version.
    ///
    /// # Arguments
    ///
    /// * `canonical_url` - The canonical URL of the resource to resolve
    /// * `fhir_version` - The FHIR version to filter by (e.g., "4.0.1", "5.0.0")
    ///
    /// # Returns
    ///
    /// Returns the resolved resource if found in the specified FHIR version,
    /// or an error if the resource is not found or resolution fails.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::CanonicalManager;
    /// # async fn example(manager: &CanonicalManager) -> Result<(), Box<dyn std::error::Error>> {
    /// // Resolve Patient resource for FHIR R4 (4.0.1)
    /// let resource = manager.resolve_with_fhir_version(
    ///     "http://hl7.org/fhir/StructureDefinition/Patient",
    ///     "4.0.1"
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[tracing::instrument(name = "manager.resolve_with_fhir_version", skip(self), fields(canonical = %canonical_url, fhir_version = %fhir_version))]
    pub async fn resolve_with_fhir_version(
        &self,
        canonical_url: &str,
        fhir_version: &str,
    ) -> Result<resolver::ResolvedResource> {
        let tracker = self
            .performance_monitor
            .start_operation("resolve_with_fhir_version");
        let result = self
            .resolver
            .resolve_with_fhir_version(canonical_url, fhir_version)
            .await;
        let duration = tracker.finish();

        // Record search operation metrics
        self.performance_monitor
            .record_search_operation(duration, false)
            .await;

        // Log performance metrics if enabled
        if self.config.optimization.enable_metrics {
            debug!(
                "FHIR version-specific resolution took {:?} for: {} (FHIR {})",
                duration, canonical_url, fhir_version
            );
        }

        result
    }

    /// Search for FHIR resources
    pub async fn search(&self) -> search::SearchQueryBuilder {
        search::SearchQueryBuilder::with_engine(Arc::clone(&self.search_engine))
    }

    /// Resolve a logical FHIR ID within one installed package or FHIR release.
    ///
    /// IDs are case-sensitive. Missing and ambiguous matches are distinct
    /// [resolution errors](error::ResolutionError). See [`CanonicalResolver::resolve_by_id`].
    ///
    /// ```rust,no_run
    /// use octofhir_canonical_core::{CanonicalManager, ResourceScope};
    /// # async fn example(manager: &CanonicalManager) -> octofhir_canonical_core::Result<()> {
    /// let scope = ResourceScope::Package { name: "hl7.fhir.r4.core", version: "4.0.1" };
    /// let profile = manager.resolve_by_id("StructureDefinition", "Patient", scope).await?;
    /// assert_eq!(profile.resource.content["id"], "Patient");
    /// # Ok(())
    /// # }
    /// ```
    pub async fn resolve_by_id(
        &self,
        resource_type: &str,
        id: &str,
        scope: ResourceScope<'_>,
    ) -> Result<resolver::ResolvedResource> {
        self.resolver.resolve_by_id(resource_type, id, scope).await
    }

    /// Find indexed candidates by type and case-insensitive ID across packages.
    /// Use [`Self::resolve_by_id`] to require a unique, case-sensitive match.
    pub async fn find_by_type_and_id(
        &self,
        resource_type: &str,
        id: &str,
    ) -> Result<Vec<ResourceIndex>> {
        self.storage
            .search_storage()
            .find_by_type_and_id(resource_type.to_string(), id.to_string())
            .await
    }

    /// Find resource by exact resource type and Name match (fast path, no text search)
    /// Useful for US Core profiles with names like "USCoreMedicationRequestProfile"
    pub async fn find_by_type_and_name(
        &self,
        resource_type: &str,
        name: &str,
    ) -> Result<Vec<ResourceIndex>> {
        self.storage
            .search_storage()
            .find_by_type_and_name(resource_type.to_string(), name.to_string())
            .await
    }

    /// List all base FHIR resource type names for a given FHIR version
    /// Returns names like "Patient", "Observation", "Condition", etc.
    pub async fn list_base_resource_type_names(&self, fhir_version: &str) -> Result<Vec<String>> {
        self.storage
            .search_storage()
            .list_base_resource_type_names(fhir_version)
            .await
    }

    /// Find all resources by resource type and package name
    /// This queries the database directly without any caching - fast and reliable
    pub async fn find_by_type_and_package(
        &self,
        resource_type: &str,
        package_name: &str,
    ) -> Result<Vec<ResourceIndex>> {
        self.storage
            .search_storage()
            .find_by_type_and_package(resource_type, package_name)
            .await
    }

    /// Get direct access to the search engine
    pub fn search_engine(&self) -> &search::SearchEngine {
        &self.search_engine
    }

    /// List installed packages
    pub async fn list_packages(&self) -> Result<Vec<String>> {
        let packages = self.storage.list_packages().await?;
        Ok(packages
            .into_iter()
            .map(|p| format!("{}@{}", p.name, p.version))
            .collect())
    }

    /// Snapshot the current installed-package set as a [`store::Lockfile`].
    ///
    /// Walks the configured `PackageStore`, materialising one
    /// `[[package]]` entry per installed package. Pulls integrity hash,
    /// resolved URL, and dependency set from the SQLite-backend
    /// `package_provenance` table when available
    /// (`SqliteStorage::get_install_provenance`); falls back to
    /// best-effort placeholders for packages installed before P2
    /// provenance landed or for custom (Postgres) backends that don't
    /// track provenance.
    ///
    /// Determinism: packages are sorted by `(name, version)` on save.
    /// See [`store::Lockfile::canonicalise`] for the full rules.
    pub async fn build_lockfile(&self) -> Result<store::Lockfile> {
        let mut lock = store::Lockfile::empty();
        let packages = self.storage.list_packages().await?;
        let mut fhir_versions: std::collections::BTreeSet<String> =
            std::collections::BTreeSet::new();

        for p in packages {
            fhir_versions.insert(p.fhir_version.clone());

            // Try to fetch real provenance; fall back to placeholders.
            // Returns `None` for both "no SQLite feature" and "no
            // provenance row" (custom backend or pre-P2 install).
            let provenance = self.lockfile_provenance_for(&p.name, &p.version).await;

            let (resolved, integrity, deps, fhir_version) = match provenance {
                Some((resolved_url, integrity, dependencies, fhir_v)) => (
                    resolved_url,
                    integrity,
                    dependencies,
                    fhir_v.unwrap_or_else(|| p.fhir_version.clone()),
                ),
                None => (
                    format!(
                        "{}/{}/{}",
                        self.config.registry.url.trim_end_matches('/'),
                        p.name,
                        p.version
                    ),
                    // Empty SRI is the sentinel that this entry has no
                    // recorded integrity. `--frozen-lockfile` (P2
                    // follow-up) refuses to verify empties and forces a
                    // re-resolve, which then populates real hashes.
                    String::new(),
                    Vec::new(),
                    p.fhir_version.clone(),
                ),
            };

            lock.upsert(store::LockedPackage {
                name: p.name.clone(),
                version: p.version.clone(),
                resolved,
                integrity,
                fhir_version: Some(fhir_version),
                dependencies: deps,
            });
        }
        lock.meta.fhir_versions = fhir_versions.into_iter().collect();
        Ok(lock)
    }

    /// Feature-gated provenance lookup. Returns `(resolved_url,
    /// integrity, dependencies, fhir_version)` when the SQLite
    /// `package_provenance` row exists, `None` otherwise (custom
    /// backend, pre-P2 install, or `sqlite` feature off).
    #[cfg(feature = "sqlite")]
    async fn lockfile_provenance_for(
        &self,
        name: &str,
        version: &str,
    ) -> Option<(String, String, Vec<String>, Option<String>)> {
        let sqlite = self.storage.sqlite_backend()?;
        let prov = sqlite
            .get_install_provenance(name, version)
            .await
            .ok()
            .flatten()?;
        Some((
            prov.resolved_url,
            prov.integrity,
            prov.dependencies,
            prov.fhir_version,
        ))
    }

    #[cfg(not(feature = "sqlite"))]
    async fn lockfile_provenance_for(
        &self,
        _name: &str,
        _version: &str,
    ) -> Option<(String, String, Vec<String>, Option<String>)> {
        None
    }

    /// Write `fcm.lock` into `project_root` using [`Self::build_lockfile`].
    ///
    /// The on-disk file is updated atomically (tmp + rename) and is
    /// byte-deterministic across machines for the same package set.
    /// Idempotent: calling repeatedly with no changes produces the same
    /// bytes.
    pub async fn write_lockfile(&self, project_root: &std::path::Path) -> Result<()> {
        let mut lock = self.build_lockfile().await?;
        lock.save(project_root).await?;
        Ok(())
    }

    /// Compare the in-memory lockfile against the on-disk `fcm.lock`
    /// under `project_root`. Returns
    /// [`error::StorageError::LockfileDrift`] on any mismatch in
    /// `(name, version, integrity, dependencies, resolved, fhir_version)`.
    ///
    /// Used by `install_packages_batch_with_options` when
    /// `frozen_lockfile = true` and exposed publicly so callers can run
    /// the same check independently (e.g. as a CI gate).
    ///
    /// Does not write to disk.
    pub async fn assert_lockfile_unchanged(&self, project_root: &std::path::Path) -> Result<()> {
        let mut current = self.build_lockfile().await?;
        current.canonicalise();

        let mut on_disk = store::Lockfile::load_or_empty(project_root).await?;
        on_disk.canonicalise();

        use std::collections::BTreeMap;
        let key = |p: &store::LockedPackage| (p.name.clone(), p.version.clone());
        let on_disk_map: BTreeMap<_, _> = on_disk.packages.iter().map(|p| (key(p), p)).collect();
        let current_map: BTreeMap<_, _> = current.packages.iter().map(|p| (key(p), p)).collect();

        let mut diffs: Vec<String> = Vec::new();
        for (k, want) in &on_disk_map {
            match current_map.get(k) {
                Some(got) => {
                    if got.integrity != want.integrity {
                        diffs.push(format!(
                            "{}@{}: integrity {} != {}",
                            k.0, k.1, want.integrity, got.integrity
                        ));
                    }
                    if got.resolved != want.resolved {
                        diffs.push(format!(
                            "{}@{}: resolved {} != {}",
                            k.0, k.1, want.resolved, got.resolved
                        ));
                    }
                    if got.dependencies != want.dependencies {
                        diffs.push(format!(
                            "{}@{}: dependencies {:?} != {:?}",
                            k.0, k.1, want.dependencies, got.dependencies
                        ));
                    }
                    if got.fhir_version != want.fhir_version {
                        diffs.push(format!(
                            "{}@{}: fhir_version {:?} != {:?}",
                            k.0, k.1, want.fhir_version, got.fhir_version
                        ));
                    }
                }
                None => diffs.push(format!(
                    "{}@{}: present in lockfile, missing after install",
                    k.0, k.1
                )),
            }
        }
        for k in current_map.keys() {
            if !on_disk_map.contains_key(k) {
                diffs.push(format!(
                    "{}@{}: installed but not present in lockfile",
                    k.0, k.1
                ));
            }
        }

        if diffs.is_empty() {
            Ok(())
        } else {
            Err(FcmError::Storage(
                crate::error::StorageError::LockfileDrift {
                    details: diffs.join("; "),
                },
            ))
        }
    }

    /// Direct handle to the bundled SQLite backend, when used.
    /// Returns `None` for custom-backend (Postgres etc.) callers.
    /// Used by the CLI `store` subcommands to reach SQLite-only
    /// helpers (`file_cas`, `verify_blobs`, GC) without growing the
    /// frozen `PackageStore` / `SearchStorage` traits.
    #[cfg(feature = "sqlite")]
    pub fn sqlite_storage_handle(&self) -> Option<&Arc<crate::sqlite_storage::SqliteStorage>> {
        self.storage.sqlite_backend()
    }

    /// Mirror every installed package into the FHIR ecosystem's
    /// shared cache at `<target_root>/<name>-<version>/package/...` so
    /// SUSHI / IG Publisher / Firely tooling pick them up without
    /// knowing about FCM.
    ///
    /// `target_root` defaults to [`crate::store::default_fhir_cache_root`]
    /// when called without an explicit override; pass an explicit path
    /// in tests to avoid touching the real `$HOME`. Files are linked
    /// (reflink → hardlink → copy) from `<packages_dir>/<name>-<version>/`,
    /// so disk usage stays flat when the destination FS supports CoW.
    pub async fn populate_fhir_cache_all(
        &self,
        target_root: Option<&std::path::Path>,
    ) -> Result<store::MaterialiseReport> {
        let target = match target_root {
            Some(p) => p.to_path_buf(),
            None => match store::default_fhir_cache_root() {
                Some(p) => p,
                None => {
                    warn!("HOME is unset; skipping ~/.fhir/packages population");
                    return Ok(store::MaterialiseReport::default());
                }
            },
        };
        tokio::fs::create_dir_all(&target).await?;

        let store_root = self.config.storage.packages_dir.clone();
        let linker = self.linker_for(&store_root, &target).await?;

        let mut total = store::MaterialiseReport::default();
        for p in self.storage.list_packages().await? {
            let source = match self.package_dir(&p.name, &p.version).await {
                Ok(source) => source,
                Err(e) => {
                    warn!(
                        "Skipping FHIR cache populate for {}@{}: {e}",
                        p.name, p.version
                    );
                    continue;
                }
            };
            let report =
                store::populate_fhir_cache(&target, &p.name, &p.version, &source, &linker).await?;
            total.merge(&report);
        }
        info!(
            "Populated FHIR cache at {}: {} files (reflink {}, hardlink {}, copy {}, skipped {})",
            target.display(),
            total.total,
            total.reflinked,
            total.hardlinked,
            total.copied,
            total.skipped
        );
        Ok(total)
    }

    /// Materialise every installed package into `<project_root>/.fcm/modules/`.
    ///
    /// Walks the storage backend's installed-package list and links each
    /// package's `package/` directory into the per-project virtual layout:
    ///
    /// ```text
    /// <project_root>/.fcm/modules/
    /// ├── <name> -> <name>@<version>/package        (symlink)
    /// └── <name>@<version>/package/...              (linked from packages_dir)
    /// ```
    ///
    /// Lives under `.fcm/` to match the project-local convention used
    /// elsewhere (`.fcm/cache`, `.fcm/packages`). Gitignore via a single
    /// `.fcm/` rule.
    ///
    /// Linking strategy is reflink → hardlink → copy ladder, probed
    /// once per call. Source bytes live in
    /// `<config.storage.packages_dir>/<name>-<version>/package/` per the
    /// install pipeline's convention. When the source directory is
    /// missing (custom backend that doesn't drop packages on disk), the
    /// package is silently skipped — caller-visible report counts only
    /// what was actually materialised.
    pub async fn materialise_packages(
        &self,
        project_root: &std::path::Path,
    ) -> Result<store::MaterialiseReport> {
        let modules_root = project_root.join(".fcm").join("modules");
        tokio::fs::create_dir_all(&modules_root).await?;
        let store_root = self.config.storage.packages_dir.clone();
        let linker = self.linker_for(&store_root, &modules_root).await?;

        let mut total = store::MaterialiseReport::default();
        for p in self.storage.list_packages().await? {
            let source = match self.package_dir(&p.name, &p.version).await {
                Ok(source) => source,
                Err(e) => {
                    warn!("Skipping materialise for {}@{}: {e}", p.name, p.version);
                    continue;
                }
            };
            let report =
                store::materialise_package(project_root, &p.name, &p.version, &source, &linker)
                    .await?;
            total.merge(&report);
        }
        info!(
            "Materialised {} files (reflink {}, hardlink {}, copy {}, skipped {}) into {}",
            total.total,
            total.reflinked,
            total.hardlinked,
            total.copied,
            total.skipped,
            modules_root.display()
        );
        Ok(total)
    }

    /// List available versions for a package from the registry.
    ///
    /// This method queries the FHIR package registry to find all available
    /// versions of a specific package.
    ///
    /// # Arguments
    ///
    /// * `name` - Package name (e.g., "hl7.fhir.us.core")
    ///
    /// # Returns
    ///
    /// * `Ok(Vec<String>)` - List of available versions sorted by semver (newest first)
    /// * `Err` - If the package is not found or network error occurs
    pub async fn list_registry_versions(&self, name: &str) -> Result<Vec<String>> {
        #[cfg(feature = "http")]
        if let Some(chain) = &self.registry_chain {
            use crate::registry_clients::FhirRegistryClient;
            return chain.list_versions(name).await;
        }
        if let Some(registry) = &self.registry_dyn {
            return registry.list_versions(name).await;
        }
        #[cfg(feature = "http")]
        if let Some(client) = &self.registry_client {
            return client.list_versions(name).await;
        }
        let _ = name;
        Err(Self::registry_unavailable())
    }

    /// Search for packages in the registry.
    ///
    /// This method searches the FHIR package registry (packages.fhir.org by default) for packages
    /// matching the query string. The search supports partial matching (ILIKE) -
    /// spaces in the query are treated as wildcards for fuzzy matching.
    ///
    /// # Arguments
    ///
    /// * `query` - Search query string (e.g., "us core", "hl7.fhir")
    ///
    /// # Returns
    ///
    /// * `Ok(Vec<registry::PackageInfo>)` - List of matching packages with their available versions
    /// * `Err` - If search fails
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::CanonicalManager;
    /// # async fn example(manager: &CanonicalManager) -> Result<(), Box<dyn std::error::Error>> {
    /// let results = manager.search_registry("us core").await?;
    /// for pkg in results {
    ///     println!("{} - {} versions available", pkg.name, pkg.versions.len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn search_registry(&self, query: &str) -> Result<Vec<RegistryPackageInfo>> {
        #[cfg(feature = "http")]
        if let Some(chain) = &self.registry_chain {
            use crate::registry_clients::{FhirRegistryClient, SearchQuery};
            let hits = chain.search(&SearchQuery::by_name(query)).await?;
            // Adapt PackageHit (per-version row) → RegistryPackageInfo
            // (per-name aggregate). Group by name and collect versions.
            let mut by_name: std::collections::HashMap<String, RegistryPackageInfo> =
                std::collections::HashMap::new();
            for h in hits {
                let entry = by_name
                    .entry(h.name.clone())
                    .or_insert_with(|| RegistryPackageInfo {
                        name: h.name.clone(),
                        versions: Vec::new(),
                        description: h.description.clone(),
                        latest_version: String::new(),
                    });
                if let Some(v) = h.version
                    && !entry.versions.contains(&v)
                {
                    entry.versions.push(v);
                }
                if entry.description.is_none() {
                    entry.description = h.description;
                }
            }
            let mut out: Vec<RegistryPackageInfo> = by_name
                .into_values()
                .map(|mut p| {
                    p.versions.sort_by(|a, b| {
                        let na = a.trim_start_matches('v');
                        let nb = b.trim_start_matches('v');
                        match (semver::Version::parse(na), semver::Version::parse(nb)) {
                            (Ok(va), Ok(vb)) => vb.cmp(&va),
                            _ => b.cmp(a),
                        }
                    });
                    p.latest_version = p
                        .versions
                        .first()
                        .cloned()
                        .unwrap_or_else(|| "unknown".to_string());
                    p
                })
                .collect();
            out.sort_by(|a, b| a.name.cmp(&b.name));
            return Ok(out);
        }
        if let Some(registry) = &self.registry_dyn {
            return registry.search_packages(query).await;
        }
        #[cfg(feature = "http")]
        if let Some(client) = &self.registry_client {
            return client.search_packages(query).await;
        }
        let _ = query;
        Err(Self::registry_unavailable())
    }

    /// Remove a FHIR package by name and version
    pub async fn remove_package(&self, name: &str, version: &str) -> Result<()> {
        info!("Removing package: {}@{}", name, version);

        let removed = self.storage.remove_package(name, version).await;
        self.invalidate_indexes();
        let removed = removed?;
        let folder = self
            .config
            .storage
            .packages_dir
            .join(format!("{name}-{version}"));
        if tokio::fs::try_exists(&folder).await.unwrap_or(false) {
            tokio::fs::remove_dir_all(&folder).await?;
        }

        if removed {
            info!("Package removed successfully: {}@{}", name, version);
            // SQLite automatically updates indexes when resources are removed
        } else {
            info!("Package not found: {}@{}", name, version);
        }
        Ok(())
    }

    /// Batch resolve multiple canonical URLs
    pub async fn batch_resolve(&self, urls: &[String]) -> Result<Vec<resolver::ResolvedResource>> {
        info!("Batch resolving {} URLs", urls.len());

        let mut results = Vec::new();
        for url in urls {
            match self.resolve(url).await {
                Ok(resolved) => results.push(resolved),
                Err(e) => {
                    // For batch operations, we continue processing even if one fails
                    tracing::warn!("Failed to resolve {}: {}", url, e);
                }
            }
        }

        Ok(results)
    }

    /// Get optimization performance metrics
    pub async fn get_optimization_metrics(&self) -> Result<OptimizationMetrics> {
        let perf_metrics = self.performance_monitor.get_metrics().await;

        Ok(OptimizationMetrics {
            change_detector_cache_size: 0, // TODO: Implement actual metrics from change_detector
            incremental_updates_count: perf_metrics.index_operations.incremental_updates_count
                as usize,
            parallel_processing_efficiency: perf_metrics.index_operations.parallel_efficiency,
            average_rebuild_time: perf_metrics.index_operations.average_incremental_time,
            storage_compression_ratio: perf_metrics.system_metrics.compression_ratio,
        })
    }

    /// Get detailed performance metrics
    pub async fn get_performance_metrics(&self) -> Result<PerformanceMetrics> {
        Ok(self.performance_monitor.get_metrics().await)
    }

    /// Get performance analysis with recommendations
    pub async fn analyze_performance(&self) -> Result<PerformanceAnalysis> {
        Ok(self.performance_monitor.analyze_performance().await)
    }

    /// Get search parameters for a specific resource type
    pub async fn get_search_parameters(
        &self,
        resource_type: &str,
    ) -> Result<Vec<SearchParameterInfo>> {
        info!(
            "Getting search parameters for resource type: {}",
            resource_type
        );

        let query = search::SearchQuery {
            text: None,
            resource_types: vec!["SearchParameter".to_string()],
            packages: vec![],
            canonical_pattern: None,
            version_constraints: vec![],
            limit: Some(1000),
            offset: Some(0),
        };

        let results = self.search_engine.search(&query).await?;
        let mut search_params = Vec::new();

        for resource_match in results.resources {
            let resource = &resource_match.resource;
            if let Some(base) = resource.content.get("base") {
                if let Some(base_array) = base.as_array() {
                    for base_type in base_array {
                        if base_type.as_str() == Some(resource_type) {
                            search_params.push(SearchParameterInfo::from_resource(resource)?);
                            break;
                        }
                    }
                } else if base.as_str() == Some(resource_type) {
                    search_params.push(SearchParameterInfo::from_resource(resource)?);
                }
            }
        }

        Ok(search_params)
    }

    /// Get change detection status for packages
    pub async fn get_package_change_status(&self) -> Result<Vec<PackageChangeStatus>> {
        let packages = self.storage.list_packages().await?;
        let mut statuses = Vec::new();

        for package in packages {
            let package_dir = self
                .config
                .storage
                .packages_dir
                .join(format!("{}-{}", package.name, package.version));

            let changes = match self.change_detector.detect_changes(&package_dir).await {
                Ok(changes) => changes,
                Err(e) => {
                    tracing::warn!(
                        "Failed to detect changes for {}@{}: {}",
                        package.name,
                        package.version,
                        e
                    );
                    continue;
                }
            };

            statuses.push(PackageChangeStatus {
                package_id: format!("{}@{}", package.name, package.version),
                has_changes: !changes.is_empty(),
                added_files: changes.added_files.len(),
                modified_files: changes.modified_files.len(),
                removed_files: changes.removed_files.len(),
            });
        }

        Ok(statuses)
    }

    /// Validate the current configuration and get recommendations
    pub fn validate_configuration(&self) -> ValidationResult {
        crate::config_validator::ConfigValidator::validate_config(&self.config)
    }

    /// Count installed packages and indexed resources. The bundled backend
    /// also reports database bytes and deduplicated payload sizes.
    pub async fn get_unified_storage_stats(&self) -> Result<UnifiedStorageStats> {
        self.storage.get_unified_stats().await
    }

    /// Check the bundled database and read and hash its indexed file blobs.
    /// Custom backends are limited to a package listing check.
    pub async fn integrity_check_unified(&self) -> Result<UnifiedIntegrityReport> {
        self.storage.integrity_check().await
    }

    /// Compact the bundled database. Custom backends handle this separately.
    pub async fn compact_storage(&self) -> Result<()> {
        self.storage.compact().await
    }

    /// Invalidate search and resolution snapshots after changing the backing
    /// store directly. Package changes made through this manager already do so.
    pub fn invalidate_indexes(&self) {
        self.resolver.invalidate();
        self.search_engine.invalidate();
    }

    /// Get a reference to the unified storage system
    pub fn storage(&self) -> &Arc<UnifiedStorage> {
        &self.storage
    }

    /// Load a FHIR package from a local directory
    ///
    /// The directory should contain a package structure:
    /// - package.json (manifest)
    /// - *.json files (FHIR resources)
    ///
    /// If package_id is None, it's read from package.json
    ///
    /// # Arguments
    ///
    /// * `path` - Path to the package directory
    /// * `package_id` - Optional package identifier (name@version). If None, read from package.json
    ///
    /// # Returns
    ///
    /// * `Ok(PackageInfo)` - Information about the loaded package
    /// * `Err` - If directory doesn't exist, package.json is missing/invalid, or loading fails
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::{CanonicalManager, FcmConfig};
    /// # use std::path::Path;
    /// # async fn example(manager: &CanonicalManager) -> Result<(), Box<dyn std::error::Error>> {
    /// // Load local package
    /// let package_info = manager.load_from_directory(
    ///     Path::new("./local-packages/hl7.fhir.us.core-custom"),
    ///     None  // Read from package.json
    /// ).await?;
    ///
    /// println!("Loaded package: {}@{}", package_info.name, package_info.version);
    /// # Ok(())
    /// # }
    /// ```
    #[tracing::instrument(name = "manager.load_from_directory", skip(self))]
    pub async fn load_from_directory(
        &self,
        path: &Path,
        package_id: Option<&str>,
    ) -> Result<PackageInfo> {
        use crate::package::{ExtractedPackage, FhirResource, PackageManifest};

        info!("Loading package from local directory: {}", path.display());

        // Validate directory exists
        if !path.exists() {
            return Err(FcmError::Package(
                crate::error::PackageError::ExtractionFailed {
                    message: format!("Directory not found: {}", path.display()),
                },
            ));
        }

        if !path.is_dir() {
            return Err(FcmError::Package(
                crate::error::PackageError::ExtractionFailed {
                    message: format!("Path is not a directory: {}", path.display()),
                },
            ));
        }

        // Read and parse package.json
        let manifest_path = path.join("package.json");
        if !manifest_path.exists() {
            return Err(FcmError::Package(
                crate::error::PackageError::ExtractionFailed {
                    message: format!("package.json not found in: {}", path.display()),
                },
            ));
        }

        let manifest_content = fs::read_to_string(&manifest_path).await.map_err(|e| {
            FcmError::Package(crate::error::PackageError::ExtractionFailed {
                message: format!("Failed to read package.json: {}", e),
            })
        })?;

        let manifest: PackageManifest = serde_json::from_str(&manifest_content).map_err(|e| {
            FcmError::Package(crate::error::PackageError::ExtractionFailed {
                message: format!("Invalid package.json: {}", e),
            })
        })?;

        // Validate package_id matches manifest if provided
        if let Some(expected_id) = package_id {
            let actual_id = format!("{}@{}", manifest.name, manifest.version);
            if expected_id != actual_id {
                warn!(
                    "Package ID mismatch: expected {}, got {}",
                    expected_id, actual_id
                );
            }
        }

        // Check for .index.json file
        let index_path = path.join(".index.json");
        let mut resources = Vec::new();

        if index_path.exists() {
            // Use .index.json to load resources
            debug!("Found .index.json, using it to load resources");

            let index_content = fs::read_to_string(&index_path).await.map_err(|e| {
                FcmError::Package(crate::error::PackageError::ExtractionFailed {
                    message: format!("Failed to read .index.json: {}", e),
                })
            })?;

            let index: PackageIndex = serde_json::from_str(&index_content).map_err(|e| {
                FcmError::Package(crate::error::PackageError::ExtractionFailed {
                    message: format!("Invalid .index.json: {}", e),
                })
            })?;

            // Load each file from the index
            for (filename, index_entry) in index.files.iter() {
                // Try multiple possible paths
                let possible_paths = vec![
                    path.join(filename),                 // root
                    path.join("package").join(filename), // package/
                    path.join(index_entry.resource_type.as_deref().unwrap_or(""))
                        .join(filename), // ResourceType/
                ];

                let mut found = false;
                for resource_path in possible_paths {
                    if resource_path.exists() {
                        match fs::read_to_string(&resource_path).await {
                            Ok(content) => {
                                match serde_json::from_str::<serde_json::Value>(&content) {
                                    Ok(json) => {
                                        resources.push(FhirResource {
                                            resource_type: index_entry
                                                .resource_type
                                                .clone()
                                                .or_else(|| {
                                                    json.get("resourceType")
                                                        .and_then(|v| v.as_str())
                                                        .map(String::from)
                                                })
                                                .unwrap_or_else(|| "Unknown".to_string()),
                                            id: index_entry
                                                .id
                                                .clone()
                                                .or_else(|| {
                                                    json.get("id")
                                                        .and_then(|v| v.as_str())
                                                        .map(String::from)
                                                })
                                                .unwrap_or_else(|| "unknown".to_string()),
                                            url: index_entry.url.clone().or_else(|| {
                                                json.get("url")
                                                    .and_then(|v| v.as_str())
                                                    .map(String::from)
                                            }),
                                            version: index_entry.version.clone().or_else(|| {
                                                json.get("version")
                                                    .and_then(|v| v.as_str())
                                                    .map(String::from)
                                            }),
                                            content: json,
                                            file_path: resource_path,
                                        });
                                        found = true;
                                        break;
                                    }
                                    Err(e) => {
                                        warn!("Invalid JSON in {}: {}", resource_path.display(), e);
                                    }
                                }
                            }
                            Err(e) => {
                                warn!("Failed to read {}: {}", resource_path.display(), e);
                            }
                        }
                    }
                }

                if !found {
                    warn!("File listed in .index.json not found: {}", filename);
                }
            }

            info!(
                "Loaded {} resources from .index.json in {}",
                resources.len(),
                path.display()
            );
        } else {
            // Fallback: recursively scan directory for .json resource files
            debug!("No .index.json found, scanning directory recursively");

            fn scan_directory_recursive<'a>(
                dir_path: &'a Path,
                resources: &'a mut Vec<FhirResource>,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>
            {
                Box::pin(async move {
                    let mut entries = fs::read_dir(dir_path).await.map_err(|e| {
                        FcmError::Package(crate::error::PackageError::ExtractionFailed {
                            message: format!("Failed to read directory: {}", e),
                        })
                    })?;

                    while let Some(entry) = entries.next_entry().await.map_err(|e| {
                        FcmError::Package(crate::error::PackageError::ExtractionFailed {
                            message: format!("Failed to read directory entry: {}", e),
                        })
                    })? {
                        let entry_path = entry.path();

                        if entry_path.is_dir() {
                            // Recursively scan subdirectories
                            scan_directory_recursive(&entry_path, resources).await?;
                        } else if entry_path.extension().and_then(|e| e.to_str()) == Some("json") {
                            // Skip package.json and .index.json
                            if let Some(filename) = entry_path.file_name().and_then(|n| n.to_str())
                                && (filename == "package.json" || filename.starts_with('.'))
                            {
                                continue;
                            }

                            // Read and parse resource
                            let content = match fs::read_to_string(&entry_path).await {
                                Ok(c) => c,
                                Err(e) => {
                                    warn!("Failed to read {}: {}", entry_path.display(), e);
                                    continue;
                                }
                            };

                            let json: serde_json::Value = match serde_json::from_str(&content) {
                                Ok(j) => j,
                                Err(e) => {
                                    warn!("Invalid JSON in {}: {}", entry_path.display(), e);
                                    continue;
                                }
                            };

                            // Extract resource metadata
                            let resource_type = json
                                .get("resourceType")
                                .and_then(|v| v.as_str())
                                .unwrap_or("Unknown")
                                .to_string();

                            let id = json
                                .get("id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("unknown")
                                .to_string();

                            let url = json.get("url").and_then(|v| v.as_str()).map(String::from);

                            let version = json
                                .get("version")
                                .and_then(|v| v.as_str())
                                .map(String::from);

                            resources.push(FhirResource {
                                resource_type,
                                id,
                                url,
                                version,
                                content: json,
                                file_path: entry_path,
                            });
                        }
                    }

                    Ok(())
                })
            }

            scan_directory_recursive(path, &mut resources).await?;
            info!("Found {} resources in {}", resources.len(), path.display());
        }

        // Create ExtractedPackage structure
        let extracted = ExtractedPackage {
            name: manifest.name.clone(),
            version: manifest.version.clone(),
            manifest,
            resources,
            extraction_path: path.to_path_buf(),
            raw_bytes: HashMap::new(),
        };

        // Add to storage
        self.add_package_via_store(&extracted).await?;

        // Return package info
        let fhir_version = extracted
            .manifest
            .fhir_versions
            .as_ref()
            .and_then(|versions| versions.first())
            .cloned()
            .unwrap_or_else(|| "4.0.1".to_string());
        Ok(PackageInfo {
            name: extracted.name,
            version: extracted.version,
            fhir_version,
            installed_at: chrono::Utc::now(),
            resource_count: extracted.resources.len(),
        })
    }

    /// Load individual resources from directory without package.json
    ///
    /// All .json files are loaded and indexed under the given namespace.
    /// Resources must have valid resourceType, url/id fields.
    ///
    /// The namespace is used for grouping (e.g., "local", "test-fixtures")
    ///
    /// # Arguments
    ///
    /// * `path` - Path to the resources directory
    /// * `namespace` - Namespace for grouping these resources
    ///
    /// # Returns
    ///
    /// * `Ok(usize)` - Number of resources loaded
    /// * `Err` - If directory doesn't exist or loading fails
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::{CanonicalManager, FcmConfig};
    /// # use std::path::Path;
    /// # async fn example(manager: &CanonicalManager) -> Result<(), Box<dyn std::error::Error>> {
    /// // Load loose resources
    /// let count = manager.load_resources_from_directory(
    ///     Path::new("./input/resources"),
    ///     "project-resources"
    /// ).await?;
    ///
    /// println!("Loaded {} resources", count);
    /// # Ok(())
    /// # }
    /// ```
    #[tracing::instrument(name = "manager.load_resources_from_directory", skip(self))]
    pub async fn load_resources_from_directory(
        &self,
        path: &Path,
        namespace: &str,
    ) -> Result<usize> {
        use crate::package::{ExtractedPackage, FhirResource, PackageManifest};

        info!(
            "Loading resources from directory: {} (namespace: {})",
            path.display(),
            namespace
        );

        // Validate directory exists
        if !path.exists() {
            return Err(FcmError::Package(
                crate::error::PackageError::ExtractionFailed {
                    message: format!("Directory not found: {}", path.display()),
                },
            ));
        }

        if !path.is_dir() {
            return Err(FcmError::Package(
                crate::error::PackageError::ExtractionFailed {
                    message: format!("Path is not a directory: {}", path.display()),
                },
            ));
        }

        // Scan directory for .json resource files
        let mut resources = Vec::new();
        let mut entries = fs::read_dir(path).await.map_err(|e| {
            FcmError::Package(crate::error::PackageError::ExtractionFailed {
                message: format!("Failed to read directory: {}", e),
            })
        })?;

        while let Some(entry) = entries.next_entry().await.map_err(|e| {
            FcmError::Package(crate::error::PackageError::ExtractionFailed {
                message: format!("Failed to read directory entry: {}", e),
            })
        })? {
            let entry_path = entry.path();

            // Skip non-JSON files
            if entry_path.extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }

            // Skip package.json
            if entry_path.file_name().and_then(|n| n.to_str()) == Some("package.json") {
                continue;
            }

            // Read and parse resource
            let content = match fs::read_to_string(&entry_path).await {
                Ok(c) => c,
                Err(e) => {
                    warn!("Failed to read {}: {}", entry_path.display(), e);
                    continue;
                }
            };

            let json: serde_json::Value = match serde_json::from_str(&content) {
                Ok(j) => j,
                Err(e) => {
                    warn!("Invalid JSON in {}: {}", entry_path.display(), e);
                    continue;
                }
            };

            // Validate resource has resourceType
            let resource_type = match json.get("resourceType").and_then(|v| v.as_str()) {
                Some(rt) => rt.to_string(),
                None => {
                    warn!("Skipping {}: missing resourceType", entry_path.display());
                    continue;
                }
            };

            // Extract id (required)
            let id = match json.get("id").and_then(|v| v.as_str()) {
                Some(id_val) => id_val.to_string(),
                None => {
                    warn!("Skipping {}: missing id", entry_path.display());
                    continue;
                }
            };

            let url = json.get("url").and_then(|v| v.as_str()).map(String::from);

            let version = json
                .get("version")
                .and_then(|v| v.as_str())
                .map(String::from);

            resources.push(FhirResource {
                resource_type,
                id,
                url,
                version,
                content: json,
                file_path: entry_path,
            });
        }

        let resource_count = resources.len();

        if resource_count == 0 {
            warn!("No valid resources found in {}", path.display());
            return Ok(0);
        }

        info!(
            "Found {} resources in {} (namespace: {})",
            resource_count,
            path.display(),
            namespace
        );

        // Create a synthetic package for these resources
        let manifest = PackageManifest {
            name: format!("local.{}", namespace),
            version: "dev".to_string(),
            fhir_versions: None,
            dependencies: std::collections::HashMap::new(),
            canonical: None,
            jurisdiction: None,
            package_type: Some("local-resources".to_string()),
            title: Some(format!("Local resources: {}", namespace)),
            description: Some(format!("Resources loaded from {}", path.display())),
        };

        let extracted = ExtractedPackage {
            name: manifest.name.clone(),
            version: manifest.version.clone(),
            manifest,
            resources,
            extraction_path: path.to_path_buf(),
            raw_bytes: HashMap::new(),
        };

        // Add to storage
        self.add_package_via_store(&extracted).await?;

        Ok(resource_count)
    }
}

#[cfg(test)]
#[cfg(feature = "sqlite")]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_canonical_manager_creation() {
        let temp_dir = TempDir::new().unwrap();
        let config = FcmConfig::test_config(temp_dir.path());

        let manager = CanonicalManager::new(config).await;
        assert!(manager.is_ok());
    }

    /// Empty manager produces an empty but valid lockfile.
    #[tokio::test]
    async fn write_lockfile_empty_state() {
        let storage_dir = TempDir::new().unwrap();
        let project_dir = TempDir::new().unwrap();
        let config = FcmConfig::test_config(storage_dir.path());
        let manager = CanonicalManager::new(config).await.unwrap();

        manager.write_lockfile(project_dir.path()).await.unwrap();
        let path = project_dir.path().join("fcm.lock");
        assert!(path.exists(), "fcm.lock should be created");

        let body = tokio::fs::read_to_string(&path).await.unwrap();
        assert!(
            body.contains(&format!("version = {}", store::Lockfile::CURRENT_VERSION)),
            "lockfile should declare its version, got:\n{body}"
        );
        assert!(
            !body.contains("[[package]]"),
            "no packages installed → no [[package]] entries"
        );
    }

    /// Two writes from the same package set produce byte-identical files.
    #[tokio::test]
    async fn write_lockfile_is_deterministic() {
        let storage_dir = TempDir::new().unwrap();
        let project_dir = TempDir::new().unwrap();
        let config = FcmConfig::test_config(storage_dir.path());
        let manager = CanonicalManager::new(config).await.unwrap();

        manager.write_lockfile(project_dir.path()).await.unwrap();
        let first = tokio::fs::read(project_dir.path().join("fcm.lock"))
            .await
            .unwrap();
        manager.write_lockfile(project_dir.path()).await.unwrap();
        let second = tokio::fs::read(project_dir.path().join("fcm.lock"))
            .await
            .unwrap();
        assert_eq!(first, second, "deterministic write must produce same bytes");
    }
}
