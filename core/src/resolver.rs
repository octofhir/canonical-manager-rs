//! Canonical URL resolution

mod shared;
pub use shared::ResolutionCache;

use crate::domain::{
    CanonicalWithVersion, PackageInfo, PackageVersion, ResourceIndex, ResourceMetadata,
    looks_like_version,
};
use crate::error::{ResolutionError, Result};
use crate::package::FhirResource;
use crate::traits::SearchStorage;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::OnceCell;
use tracing::{debug, info, warn};
use url::Url;

/// Service for resolving canonical URLs to FHIR resources.
///
/// The `CanonicalResolver` provides sophisticated canonical URL resolution
/// with support for version fallbacks, fuzzy matching, and configurable
/// resolution strategies. It works with the indexed storage system to
/// efficiently locate FHIR resources.
///
/// # Example
///
/// ```rust,no_run
/// use octofhir_canonical_core::resolver::CanonicalResolver;
/// use octofhir_canonical_core::SearchStorage;
/// use std::sync::Arc;
///
/// async fn example(
///     storage: Arc<dyn SearchStorage + Send + Sync>,
/// ) -> Result<(), Box<dyn std::error::Error>> {
///     let resolver = CanonicalResolver::new(storage).await;
///
///     let resolved = resolver.resolve("http://hl7.org/fhir/StructureDefinition/Patient").await?;
///     println!("Resolved to: {}", resolved.canonical_url);
///     Ok(())
/// }
/// ```
pub struct CanonicalResolver {
    storage: Arc<dyn SearchStorage + Send + Sync>,
    resolution_config: ResolutionConfig,
    cache: parking_lot::RwLock<Arc<ResolverCache>>,
}

// Each storage generation owns its own lazy snapshots. A slow lookup that
// started before invalidation can only populate its original generation.
#[derive(Default)]
struct ResolverCache {
    packages: OnceCell<HashMap<String, HashMap<String, PackageInfo>>>,
    #[cfg(feature = "fuzzy-search")]
    fuzzy: OnceCell<crate::fuzzy::NGramIndex>,
}

/// Configuration for canonical URL resolution behavior.
///
/// Controls how the resolver handles version preferences, fuzzy matching,
/// and package priorities during resolution.
///
/// # Example
///
/// ```rust
/// use octofhir_canonical_core::resolver::{ResolutionConfig, VersionPreference};
///
/// let config = ResolutionConfig {
///     package_priorities: vec!["hl7.fhir.us.core".to_string()],
///     version_preference: VersionPreference::Latest,
///     fuzzy_matching_threshold: 0.8,
///     enable_fuzzy_matching: true,
///     #[cfg(feature = "fuzzy-search")]
///     fuzzy_max_candidates: 200,
/// };
/// ```
#[derive(Debug, Clone)]
#[allow(missing_docs)]
pub struct ResolutionConfig {
    /// Preferred package names in descending order. Explicit release and
    /// version constraints take precedence. Ties use the newest version.
    pub package_priorities: Vec<String>,
    pub version_preference: VersionPreference,
    pub fuzzy_matching_threshold: f64,
    pub enable_fuzzy_matching: bool,
    #[cfg(feature = "fuzzy-search")]
    pub fuzzy_max_candidates: usize,
}

/// Strategy for resolving version conflicts during canonical URL resolution.
///
/// Determines how the resolver should handle cases where multiple versions
/// of a resource exist for the same canonical URL.
///
/// # Variants
///
/// * `Latest` - Always prefer the newest version
/// * `Exact` - Only match exact versions specified
/// * `Compatible` - Use semantic versioning compatibility rules
#[derive(Debug, Clone)]
#[non_exhaustive]
#[allow(missing_docs)]
pub enum VersionPreference {
    Latest,
    Exact,
    Compatible,
}

impl Default for ResolutionConfig {
    fn default() -> Self {
        Self {
            package_priorities: vec![],
            version_preference: VersionPreference::Latest,
            fuzzy_matching_threshold: 0.8,
            enable_fuzzy_matching: false,
            #[cfg(feature = "fuzzy-search")]
            fuzzy_max_candidates: 200,
        }
    }
}

/// Result of successful canonical URL resolution.
///
/// Contains the resolved FHIR resource along with metadata about
/// how the resolution was performed and which package provided the resource.
///
/// # Example
///
/// ```rust,no_run
/// # use octofhir_canonical_core::resolver::ResolvedResource;
/// # fn example(resolved: ResolvedResource) {
/// println!("Resolved URL: {}", resolved.canonical_url);
/// println!("Resource type: {}", resolved.resource.resource_type);
/// println!("From package: {}@{}", resolved.package_info.name, resolved.package_info.version);
/// # }
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(missing_docs)]
pub struct ResolvedResource {
    pub canonical_url: String,
    pub resource: FhirResource,
    pub package_info: PackageInfo,
    pub resolution_path: ResolutionPath,
    pub metadata: ResourceMetadata,
}

/// An explicit boundary for a logical FHIR ID. Both scopes use exact matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceScope<'a> {
    /// A single installed package, using the package version from its manifest.
    Package {
        /// Package name.
        name: &'a str,
        /// Installed package version, independent of the resource's business version.
        version: &'a str,
    },
    /// All packages indexed under this FHIR release, for example `4.0.1`.
    FhirVersion(&'a str),
}

impl ResourceScope<'_> {
    fn contains(self, entry: &ResourceIndex) -> bool {
        match self {
            Self::Package { name, version } => {
                entry.package_name == name && entry.package_version == version
            }
            Self::FhirVersion(version) => entry.fhir_version == version,
        }
    }

    fn validate(self) -> std::result::Result<(), ResolutionError> {
        match self {
            Self::Package { name, version }
                if !name.trim().is_empty() && !version.trim().is_empty() =>
            {
                Ok(())
            }
            Self::FhirVersion(version) if !version.trim().is_empty() => Ok(()),
            _ => Err(ResolutionError::InvalidResourceLookup {
                reason: "provide a package name and version or a FHIR release",
            }),
        }
    }
}

impl std::fmt::Display for ResourceScope<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Package { name, version } => write!(f, "package {name}@{version}"),
            Self::FhirVersion(version) => write!(f, "FHIR {version}"),
        }
    }
}

pub(crate) fn validate_resource_id(
    resource_type: &str,
    id: &str,
) -> std::result::Result<(), ResolutionError> {
    if !resource_type.starts_with(|c: char| c.is_ascii_uppercase())
        || !resource_type.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err(ResolutionError::InvalidResourceLookup {
            reason: "expected a resource type such as StructureDefinition",
        });
    }
    if !(1..=64).contains(&id.len())
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'))
    {
        return Err(ResolutionError::InvalidResourceLookup {
            reason: "a FHIR id must contain 1 to 64 ASCII letters, digits, dots or hyphens",
        });
    }
    Ok(())
}

/// Information about how a canonical URL was resolved.
///
/// Provides transparency into the resolution process, indicating whether
/// an exact match was found or if fallback mechanisms were used.
///
/// # Variants
///
/// * `ExactMatch` - Direct match found for the requested URL
/// * `ResourceId` - A unique type and logical ID within an explicit scope
/// * `VersionFallback` - Resolved by falling back to a different version
/// * `PackageFallback` - Resolved by searching alternative packages
/// * `FuzzyMatch` - Resolved using fuzzy string matching
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
#[allow(missing_docs)]
pub enum ResolutionPath {
    ExactMatch,
    ResourceId,
    VersionFallback { requested: String, resolved: String },
    PackageFallback { packages: Vec<String> },
    FuzzyMatch { similarity: f64 },
}

/// Keep only positions into the owned output. Borrow the full input keys
/// so pinned and unpinned requests never collide. A failed read leaves
/// the entry vacant, allowing retries after transient backend errors.
pub(crate) async fn batch_successes<'a, F>(
    urls: &'a [String],
    resolve: impl Fn(&'a str) -> F,
) -> Vec<ResolvedResource>
where
    F: Future<Output = Result<ResolvedResource>>,
{
    use std::collections::hash_map::Entry;
    let mut results: Vec<ResolvedResource> = Vec::new();
    let mut positions: HashMap<&str, usize> = HashMap::new();
    for url in urls {
        match positions.entry(url.as_str()) {
            Entry::Occupied(slot) => results.push(results[*slot.get()].clone()),
            Entry::Vacant(slot) => match resolve(url).await {
                Ok(resource) => {
                    slot.insert(results.len());
                    results.push(resource);
                }
                Err(error) => warn!("Failed to resolve URL {url}: {error}"),
            },
        }
    }
    results
}

impl CanonicalResolver {
    /// Creates a new canonical resolver with default configuration.
    ///
    /// # Arguments
    ///
    /// * `storage` - Shared reference to the indexed storage system
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use octofhir_canonical_core::resolver::CanonicalResolver;
    /// use octofhir_canonical_core::SearchStorage;
    /// use std::sync::Arc;
    ///
    /// async fn resolver(storage: Arc<dyn SearchStorage + Send + Sync>) -> CanonicalResolver {
    ///     CanonicalResolver::new(storage).await
    /// }
    /// ```
    pub async fn new(storage: Arc<dyn SearchStorage + Send + Sync>) -> Self {
        Self::with_config(storage, ResolutionConfig::default()).await
    }

    /// Creates a new canonical resolver with custom configuration.
    ///
    /// # Arguments
    ///
    /// * `storage` - Shared reference to the indexed storage system
    /// * `config` - Custom resolution configuration
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use octofhir_canonical_core::resolver::{CanonicalResolver, ResolutionConfig, VersionPreference};
    /// use octofhir_canonical_core::SearchStorage;
    /// use std::sync::Arc;
    ///
    /// async fn resolver(storage: Arc<dyn SearchStorage + Send + Sync>) -> CanonicalResolver {
    ///     let config = ResolutionConfig {
    ///         version_preference: VersionPreference::Latest,
    ///         enable_fuzzy_matching: false,
    ///         ..Default::default()
    ///     };
    ///
    ///     CanonicalResolver::with_config(storage, config).await
    /// }
    /// ```
    pub async fn with_config(
        storage: Arc<dyn SearchStorage + Send + Sync>,
        config: ResolutionConfig,
    ) -> Self {
        Self {
            storage,
            resolution_config: config,
            cache: Default::default(),
        }
    }

    /// Drop cached package metadata and fuzzy candidates after a direct
    /// storage change. Manager operations invalidate their own resolver.
    /// Snapshots are rebuilt only on demand.
    pub fn invalidate(&self) {
        *self.cache.write() = Arc::default();
    }

    async fn package_info(&self, name: &str, version: &str) -> Result<PackageInfo> {
        let mut snapshot = Arc::clone(&self.cache.read());
        if let Some(packages) = snapshot.packages.get() {
            if let Some(info) = packages
                .get(name)
                .and_then(|versions| versions.get(version))
            {
                return Ok(info.clone());
            }
            // A direct storage user may install a new coordinate between
            // resolves. Refresh once on a miss, sharing any concurrent refresh.
            let mut active = self.cache.write();
            if Arc::ptr_eq(&active, &snapshot) {
                *active = Arc::default();
            }
            snapshot = Arc::clone(&active);
        }
        let packages = snapshot
            .packages
            .get_or_try_init(|| async {
                let mut packages: HashMap<String, HashMap<String, PackageInfo>> = HashMap::new();
                for package in self.storage.list_packages().await? {
                    packages
                        .entry(package.name.clone())
                        .or_default()
                        .insert(package.version.clone(), package);
                }
                Result::Ok(packages)
            })
            .await?;
        packages
            .get(name)
            .and_then(|versions| versions.get(version))
            .cloned()
            .ok_or_else(|| {
                ResolutionError::CanonicalUrlNotFound {
                    url: format!("Package {name}@{version} not found"),
                }
                .into()
            })
    }

    /// Load the unique resource with this case-sensitive logical ID in the requested scope.
    ///
    /// A missing ID returns [`ResolutionError::ResourceIdNotFound`]. Duplicate IDs
    /// return [`ResolutionError::AmbiguousResourceId`] before any resource bodies
    /// are read. Package priority, version fallback and fuzzy matching never apply.
    /// A stale index whose type or ID disagrees with the stored JSON returns
    /// [`ResolutionError::ResourceIdentityMismatch`].
    pub async fn resolve_by_id(
        &self,
        resource_type: &str,
        id: &str,
        scope: ResourceScope<'_>,
    ) -> Result<ResolvedResource> {
        validate_resource_id(resource_type, id)?;
        scope.validate()?;
        // The storage trait returns case-insensitive candidates. Preserve that API
        // for search callers and enforce exact FHIR identity here.
        let mut candidates = self
            .storage
            .find_by_type_and_id(resource_type.to_owned(), id.to_owned())
            .await?
            .into_iter()
            .filter(|entry| {
                entry.resource_type == resource_type
                    && entry.id.as_deref() == Some(id)
                    && scope.contains(entry)
            });
        let entry = candidates
            .next()
            .ok_or_else(|| ResolutionError::ResourceIdNotFound {
                reference: format!("{resource_type}/{id}"),
                scope: scope.to_string(),
            })?;
        let matches = 1 + candidates.count();
        if matches > 1 {
            return Err(ResolutionError::AmbiguousResourceId {
                reference: format!("{resource_type}/{id}"),
                scope: scope.to_string(),
                matches,
            }
            .into());
        }
        let canonical = entry.canonical_url.clone();
        let result = self
            .build_resolved_resource(&canonical, entry, ResolutionPath::ResourceId)
            .await?;
        let body = &result.resource.content;
        if body.get("resourceType").and_then(|v| v.as_str()) != Some(resource_type)
            || body.get("id").and_then(|v| v.as_str()) != Some(id)
        {
            return Err(ResolutionError::ResourceIdentityMismatch {
                reference: format!("{resource_type}/{id}"),
                package: format!(
                    "{}@{}",
                    result.package_info.name, result.package_info.version
                ),
            }
            .into());
        }
        Ok(result)
    }

    /// Resolves a canonical URL to a FHIR resource.
    ///
    /// Attempts to find a FHIR resource matching the given canonical URL using
    /// various resolution strategies including exact matching, version fallbacks,
    /// and fuzzy matching (if enabled).
    ///
    /// # Arguments
    ///
    /// * `canonical_url` - The canonical URL to resolve
    ///
    /// # Returns
    ///
    /// * `Ok(ResolvedResource)` - Successfully resolved resource with metadata
    /// * `Err(ResolutionError)` - If no matching resource could be found
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::resolver::CanonicalResolver;
    /// # async fn example(resolver: CanonicalResolver) -> Result<(), Box<dyn std::error::Error>> {
    /// let resolved = resolver.resolve("http://hl7.org/fhir/Patient").await?;
    /// println!("Resource type: {}", resolved.resource.resource_type);
    /// println!("Resolution method: {:?}", resolved.resolution_path);
    /// # Ok(())
    /// # }
    /// ```
    #[tracing::instrument(name = "resolver.resolve", skip(self), fields(canonical = %canonical_url))]
    pub async fn resolve(&self, canonical_url: &str) -> Result<ResolvedResource> {
        info!("Resolving canonical URL: {}", canonical_url);
        #[cfg(feature = "metrics")]
        let start = std::time::Instant::now();

        // Support `url|version` form per FHIR semantics
        let parsed = CanonicalWithVersion::parse(canonical_url);
        let base = parsed.canonical;

        // A pinned version (`url|version`) resolves to that version or to
        // nothing: never to another version of the same URL, nor through the
        // fuzzy or fallback steps below.
        if let Some(ver) = parsed.version {
            if let Some(resource_index) = self
                .resolve_with_version_candidates(&base, &ver, None)
                .await?
            {
                debug!("Resolved via version-specific selection");
                return self
                    .build_resolved_resource(&base, resource_index, ResolutionPath::ExactMatch)
                    .await;
            }
            return Err(ResolutionError::CanonicalUrlNotFound {
                url: format!("{base}|{}", ver.original),
            }
            .into());
        }

        if let Some(resolved) = self.resolve_exact(&base, &base, None).await? {
            return Ok(resolved);
        }

        // A version in an earlier path component (such as /v2/ValueSet)
        // belongs to the resource identity. Only strip a final version.
        if !matches!(
            self.resolution_config.version_preference,
            VersionPreference::Exact
        ) && let Some(base_url) = fallback_base(&base)
            && let Some(resource_index) = self.fallback_candidate(base_url, None).await?
            && resource_index.canonical_url != base
            && resource_index.matches_base(base_url)
        {
            let resolved = resource_index.canonical_url.clone();
            return self
                .build_resolved_resource(
                    &base,
                    resource_index,
                    ResolutionPath::VersionFallback {
                        requested: base.clone(),
                        resolved,
                    },
                )
                .await;
        }

        // Try fuzzy matching last if enabled
        if self.resolution_config.enable_fuzzy_matching
            && let Some((resource_index, similarity)) = self.fuzzy_match(&base).await?
        {
            debug!("Found fuzzy match with similarity: {:.2}", similarity);
            return self
                .build_resolved_resource(
                    &base,
                    resource_index,
                    ResolutionPath::FuzzyMatch { similarity },
                )
                .await;
        }

        let result = Err(ResolutionError::CanonicalUrlNotFound { url: base }.into());

        #[cfg(feature = "metrics")]
        {
            metrics::histogram!("resolve_latency_ms")
                .record(start.elapsed().as_secs_f64() * 1000.0);
        }

        result
    }

    fn compare_candidates(&self, a: &ResourceIndex, b: &ResourceIndex) -> std::cmp::Ordering {
        let rank = |item: &ResourceIndex| {
            self.resolution_config
                .package_priorities
                .iter()
                .position(|name| name == &item.package_name)
                .unwrap_or(usize::MAX)
        };
        // Earlier entries in the configuration win a max_by comparison.
        rank(b).cmp(&rank(a)).then_with(|| a.compare_version(b))
    }

    async fn resolve_exact(
        &self,
        requested_url: &str,
        canonical: &str,
        release: Option<&str>,
    ) -> Result<Option<ResolvedResource>> {
        // Storage can select the winner and its content address together.
        // A resolver-specific package order still needs every candidate.
        if self.resolution_config.package_priorities.is_empty() {
            let Some((index, resource)) = self
                .storage
                .find_resource_with_content(canonical, release)
                .await?
            else {
                return Ok(None);
            };
            self.assemble_resource(requested_url, index, resource, ResolutionPath::ExactMatch)
                .await
                .map(Some)
        } else {
            let Some(index) = self.exact_candidate(canonical, release).await? else {
                return Ok(None);
            };
            self.build_resolved_resource(requested_url, index, ResolutionPath::ExactMatch)
                .await
                .map(Some)
        }
    }

    async fn exact_candidate(
        &self,
        canonical: &str,
        release: Option<&str>,
    ) -> Result<Option<ResourceIndex>> {
        // Keep the indexed lookup for the default policy. A resolver-local
        // preference must see every matching package, including older ones.
        if self.resolution_config.package_priorities.is_empty() {
            return match release {
                Some(version) => {
                    self.storage
                        .find_resource_with_fhir_version(canonical, version)
                        .await
                }
                None => self.storage.find_resource(canonical).await,
            };
        }
        Ok(self
            .storage
            .find_by_base_url(canonical)
            .await?
            .into_iter()
            .filter(|item| {
                item.canonical_url == canonical && release.is_none_or(|v| item.fhir_version == v)
            })
            .max_by(|a, b| self.compare_candidates(a, b)))
    }

    async fn fallback_candidate(
        &self,
        base: &str,
        release: Option<&str>,
    ) -> Result<Option<ResourceIndex>> {
        if release.is_none() && self.resolution_config.package_priorities.is_empty() {
            return self.storage.find_latest_by_base_url(base).await;
        }
        Ok(self
            .storage
            .find_by_base_url(base)
            .await?
            .into_iter()
            .filter(|item| {
                item.matches_base(base) && release.is_none_or(|v| item.fhir_version == v)
            })
            .max_by(|a, b| self.compare_candidates(a, b)))
    }

    async fn resolve_with_version_candidates(
        &self,
        base_canonical: &str,
        desired: &PackageVersion,
        fhir_version: Option<&str>,
    ) -> Result<Option<ResourceIndex>> {
        let preference = &self.resolution_config.version_preference;
        let compatible = match (preference, &desired.semver) {
            (VersionPreference::Compatible, Some(want)) => {
                semver::VersionReq::parse(&format!("^{want}")).ok()
            }
            _ => None,
        };
        // Never treat a complete SemVer pin as a dotted prefix. For example,
        // a full prerelease like 1.0.0-beta must not select 1.0.0-beta.2.
        let partial = desired.semver.is_none() && !matches!(preference, VersionPreference::Exact);
        let quality = |version: &str| {
            if version == desired.original {
                Some(3)
            } else if partial
                && version
                    .strip_prefix(desired.original.as_str())
                    .is_some_and(|suffix| suffix.starts_with('.'))
            {
                Some(2)
            } else if let Some(req) = &compatible
                && semver::Version::parse(version.trim_start_matches('v'))
                    .is_ok_and(|v| req.matches(&v))
            {
                Some(1)
            } else {
                None
            }
        };
        // Prefer an exact pin over partial and compatible matches. Only then
        // compare package priorities and versions, without sorting the catalog.
        Ok(self
            .storage
            .find_by_base_url(base_canonical)
            .await?
            .into_iter()
            .filter(|item| {
                item.matches_base(base_canonical)
                    && fhir_version.is_none_or(|v| item.fhir_version == v)
            })
            .filter_map(|item| {
                let score = quality(item.version.as_deref()?)?;
                // A version path is a fallback identity. Never let one
                // shadow the requested URL and exact business version.
                let exact = item.canonical_url == base_canonical
                    && item.version.as_deref() == Some(desired.original.as_str());
                Some(((exact, score), item))
            })
            .max_by(|(qa, a), (qb, b)| qa.cmp(qb).then_with(|| self.compare_candidates(a, b)))
            .map(|(_, item)| item))
    }

    /// Resolves a canonical URL to a specific version of a FHIR resource.
    ///
    /// Attempts to find a FHIR resource matching both the canonical URL and
    /// the specified version. This is more restrictive than regular resolution.
    ///
    /// # Arguments
    ///
    /// * `canonical_url` - The canonical URL to resolve
    /// * `version` - The specific version to match
    ///
    /// # Returns
    ///
    /// * `Ok(ResolvedResource)` - Successfully resolved resource with exact version
    /// * `Err(ResolutionError)` - If no matching resource with that version is found
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::resolver::CanonicalResolver;
    /// # async fn example(resolver: CanonicalResolver) -> Result<(), Box<dyn std::error::Error>> {
    /// let resolved = resolver.resolve_with_version(
    ///     "http://hl7.org/fhir/Patient",
    ///     "4.0.1"
    /// ).await?;
    /// println!("Found version: {:?}", resolved.resource.version);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn resolve_with_version(
        &self,
        canonical_url: &str,
        version: &str,
    ) -> Result<ResolvedResource> {
        info!(
            "Resolving canonical URL: {} with version: {}",
            canonical_url, version
        );

        // First try with version-specific URL if not already included
        let versioned_url =
            if canonical_url.trim_end_matches('/').rsplit('/').next() == Some(version) {
                canonical_url.to_string()
            } else {
                format!("{}/{}", canonical_url.trim_end_matches('/'), version)
            };

        // One prefix read covers the canonical and its version paths.
        // A version stated in the requested path can stand in for a missing
        // business version, but never overrides a contradictory one.
        if let Some(resource_index) = self
            .storage
            .find_by_base_url(canonical_url)
            .await?
            .into_iter()
            .filter_map(|item| {
                let declared = item.version.as_deref();
                let rank = if item.canonical_url == canonical_url && declared == Some(version) {
                    3
                } else if item.canonical_url == versioned_url
                    && declared.is_none_or(|v| v == version)
                {
                    2
                } else if item.matches_base(canonical_url) && declared == Some(version) {
                    1
                } else {
                    return None;
                };
                Some((rank, item))
            })
            .max_by(|(qa, a), (qb, b)| qa.cmp(qb).then_with(|| self.compare_candidates(a, b)))
            .map(|(_, item)| item)
        {
            return self
                .build_resolved_resource(canonical_url, resource_index, ResolutionPath::ExactMatch)
                .await;
        }

        Err(ResolutionError::CanonicalUrlNotFound {
            url: format!("{canonical_url}@{version}"),
        }
        .into())
    }
    /// Resolves a canonical URL to a FHIR resource filtered by FHIR version.
    ///
    /// This method is useful when you need to resolve resources in a specific FHIR version context,
    /// such as when compiling FSH projects or running a FHIR server with a specific FHIR version.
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
    pub async fn resolve_with_fhir_version(
        &self,
        canonical_url: &str,
        fhir_version: &str,
    ) -> Result<ResolvedResource> {
        info!(
            "Resolving canonical URL: {} with FHIR version: {}",
            canonical_url, fhir_version
        );

        // A resource version and a FHIR release are independent constraints.
        // Apply the release filter before selecting an exact or partial pin.
        let parsed = CanonicalWithVersion::parse(canonical_url);
        let base = &parsed.canonical;
        if let Some(version) = &parsed.version {
            let resource_index = self
                .resolve_with_version_candidates(base, version, Some(fhir_version))
                .await?
                .ok_or_else(|| ResolutionError::CanonicalUrlNotFound {
                    url: format!("{canonical_url} (FHIR version: {fhir_version})"),
                })?;
            return self
                .build_resolved_resource(canonical_url, resource_index, ResolutionPath::ExactMatch)
                .await;
        }

        if let Some(resolved) = self
            .resolve_exact(canonical_url, base, Some(fhir_version))
            .await?
        {
            return Ok(resolved);
        }

        let best = if matches!(
            self.resolution_config.version_preference,
            VersionPreference::Exact
        ) {
            None
        } else if let Some(fallback) = fallback_base(base) {
            self.fallback_candidate(fallback, Some(fhir_version))
                .await?
        } else {
            None
        };
        if let Some(best) = best {
            let resolved = best.canonical_url.clone();
            return self
                .build_resolved_resource(
                    canonical_url,
                    best,
                    ResolutionPath::VersionFallback {
                        requested: canonical_url.to_string(),
                        resolved,
                    },
                )
                .await;
        }

        Err(ResolutionError::CanonicalUrlNotFound {
            url: format!("{canonical_url} (FHIR version: {fhir_version})"),
        }
        .into())
    }

    /// Resolves multiple canonical URLs in a single operation.
    ///
    /// Returns successful resolutions in input order, with independent copies
    /// for duplicates. Identical URLs reuse the first successful lookup within
    /// this call. Failed resolutions are logged and may be retried.
    ///
    /// # Arguments
    ///
    /// * `urls` - Slice of canonical URLs to resolve
    ///
    /// # Returns
    ///
    /// * `Ok(Vec<ResolvedResource>)` - Vector of successfully resolved resources
    /// * `Err(ResolutionError)` - Only if all URLs failed to resolve
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::resolver::CanonicalResolver;
    /// # async fn example(resolver: CanonicalResolver) -> Result<(), Box<dyn std::error::Error>> {
    /// let urls = vec![
    ///     "http://hl7.org/fhir/Patient".to_string(),
    ///     "http://hl7.org/fhir/Observation".to_string(),
    /// ];
    ///
    /// let resolved = resolver.batch_resolve(&urls).await?;
    /// println!("Resolved {} out of {} URLs", resolved.len(), urls.len());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn batch_resolve(&self, urls: &[String]) -> Result<Vec<ResolvedResource>> {
        info!("Batch resolving {} URLs", urls.len());

        let results = batch_successes(urls, |url| self.resolve(url)).await;

        if results.is_empty() && !urls.is_empty() {
            return Err(ResolutionError::CanonicalUrlNotFound {
                url: format!("Batch resolution failed for all {} URLs", urls.len()),
            }
            .into());
        }

        debug!(
            "Batch resolved {}/{} URLs successfully",
            results.len(),
            urls.len()
        );
        Ok(results)
    }

    /// Resolves a resource by its name field (SUSHI-compatible).
    ///
    /// This method enables resolution of resources by their `name` field,
    /// which is necessary for SUSHI compatibility. For example, when a FSH file uses
    /// `Parent: USCoreVitalSignsProfile`, SUSHI can find the resource with
    /// `name="USCoreVitalSignsProfile"` even though the canonical URL is different.
    /// Case-insensitive name matches are ranked by configured package priority,
    /// then by business version and package version.
    ///
    /// # Arguments
    ///
    /// * `name` - The name of the resource to find
    ///
    /// # Returns
    ///
    /// * `Ok(ResolvedResource)` - Successfully resolved resource by name
    /// * `Err(ResolutionError)` - If no resource with that name is found
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::resolver::CanonicalResolver;
    /// # async fn example(resolver: CanonicalResolver) -> Result<(), Box<dyn std::error::Error>> {
    /// // Find US Core Patient profile by its name field
    /// let resolved = resolver.resolve_by_name("USCorePatientProfile").await?;
    /// println!("Found: {}", resolved.canonical_url);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn resolve_by_name(&self, name: &str) -> Result<ResolvedResource> {
        info!("Resolving by name: {}", name);

        // The single-row storage lookup can hide a newer or preferred package.
        // Rank index rows before fetching a body. The key lookup also returns
        // ID and URL matches, which are not valid substitutes for a name.
        let folded = name.to_lowercase();
        if let Some(resource_index) = self
            .storage
            .find_resource_infos(name, None, None)
            .await?
            .into_iter()
            .filter(|item| {
                item.name.as_deref().is_some_and(|candidate| {
                    candidate.eq_ignore_ascii_case(&folded)
                        || (!candidate.is_ascii() && candidate.to_lowercase() == folded)
                })
            })
            .max_by(|a, b| self.compare_candidates(a, b))
        {
            debug!("Found resource by name: {}", name);
            let canonical_url = resource_index.canonical_url.clone();
            return self
                .build_resolved_resource(&canonical_url, resource_index, ResolutionPath::ExactMatch)
                .await;
        }

        Err(ResolutionError::CanonicalUrlNotFound {
            url: format!("No resource found with name: {}", name),
        }
        .into())
    }

    /// Returns a list of all canonical URLs available in storage.
    ///
    /// This provides a complete inventory of all FHIR resources that can
    /// be resolved by this resolver instance.
    ///
    /// # Returns
    ///
    /// Vector of all canonical URLs currently indexed in storage.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use octofhir_canonical_core::resolver::CanonicalResolver;
    /// # async fn example(resolver: CanonicalResolver) -> Result<(), octofhir_canonical_core::FcmError> {
    /// let urls = resolver.list_canonical_urls().await;
    /// println!("Total resources available: {}", urls.len());
    /// for url in urls.iter().take(5) {
    ///     println!("  {}", url);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_canonical_urls(&self) -> Vec<String> {
        self.storage
            .get_cache_entries()
            .await
            .into_iter()
            .map(|ri| ri.canonical_url)
            .filter(|url| !url.contains("#")) // Filter out composite keys
            .collect()
    }

    /// Perform fuzzy matching on canonical URLs
    async fn fuzzy_match(
        &self,
        canonical_url: &str,
    ) -> Result<Option<(crate::domain::ResourceIndex, f64)>> {
        #[cfg(feature = "fuzzy-search")]
        {
            let snapshot = Arc::clone(&self.cache.read());
            let index = snapshot
                .fuzzy
                .get_or_init(|| async {
                    let entries = self.storage.get_cache_entries().await;
                    crate::fuzzy::NGramIndex::build_from_urls(
                        entries.into_iter().map(|entry| entry.canonical_url),
                    )
                })
                .await;
            let candidates =
                index.query(canonical_url, self.resolution_config.fuzzy_max_candidates);
            let mut threshold = self.resolution_config.fuzzy_matching_threshold;
            let mut best = None;
            for (url, _) in candidates {
                let similarity = calculate_similarity(canonical_url, &url);
                if similarity > threshold {
                    threshold = similarity;
                    best = Some(url);
                }
            }
            // Read only the winning resource. Fetching the full catalog to
            // look up every candidate negates the benefit of the index.
            let Some(url) = best else { return Ok(None) };
            Ok(self
                .exact_candidate(&url, None)
                .await?
                .map(|entry| (entry, threshold)))
        }
        #[cfg(not(feature = "fuzzy-search"))]
        {
            let cache_entries = self.storage.get_cache_entries().await;
            let mut best_match = None;
            let mut best_similarity = 0.0;
            for resource_index in cache_entries {
                let similarity = calculate_similarity(canonical_url, &resource_index.canonical_url);
                if similarity > self.resolution_config.fuzzy_matching_threshold
                    && similarity > best_similarity
                {
                    best_similarity = similarity;
                    best_match = Some(resource_index);
                }
            }
            let Some(best) = best_match else {
                return Ok(None);
            };
            Ok(self
                .exact_candidate(&best.canonical_url, None)
                .await?
                .map(|item| (item, best_similarity)))
        }
    }

    /// Build a resolved resource from a resource index
    async fn build_resolved_resource(
        &self,
        requested_url: &str,
        resource_index: crate::domain::ResourceIndex,
        resolution_path: ResolutionPath,
    ) -> Result<ResolvedResource> {
        // Get the full resource content
        let resource = self.storage.get_resource(&resource_index).await?;

        self.assemble_resource(requested_url, resource_index, resource, resolution_path)
            .await
    }

    async fn assemble_resource(
        &self,
        requested_url: &str,
        resource_index: ResourceIndex,
        resource: FhirResource,
        resolution_path: ResolutionPath,
    ) -> Result<ResolvedResource> {
        let package_info = self
            .package_info(
                &resource_index.package_name,
                &resource_index.package_version,
            )
            .await?;

        // Status, publisher and date live in the JSON we already loaded.
        let text = |key: &str| resource.content.get(key)?.as_str().map(str::to_owned);
        let metadata = ResourceMetadata {
            id: resource_index.id.unwrap_or_default(),
            name: resource_index.name,
            version: resource_index.version,
            status: text("status"),
            date: text("date"),
            publisher: text("publisher"),
        };

        Ok(ResolvedResource {
            canonical_url: requested_url.to_string(),
            resource,
            package_info,
            resolution_path,
            metadata,
        })
    }
}

/// Only hierarchical URLs without a query or fragment have a version path.
fn fallback_base(canonical: &str) -> Option<&str> {
    let url = Url::parse(canonical).ok()?;
    if url.cannot_be_a_base() || url.query().is_some() || url.fragment().is_some() {
        return None;
    }
    let (prefix, suffix) = canonical.rsplit_once('/')?;
    if suffix.is_empty() {
        return None;
    }
    if looks_like_version(suffix) {
        return (url.path().matches('/').count() > 1).then_some(prefix);
    }
    Some(canonical)
}

/// Normalized character edit distance. Canonicals typically share an origin
/// and a long path prefix, which cannot affect the number of edits needed.
fn calculate_similarity(a: &str, b: &str) -> f64 {
    if a == b {
        return 1.0;
    }
    let (a_len, b_len) = (a.chars().count(), b.chars().count());
    let (short, long) = if a_len <= b_len { (a, b) } else { (b, a) };
    let prefix = short
        .chars()
        .zip(long.chars())
        .take_while(|(x, y)| x == y)
        .map(|(ch, _)| ch.len_utf8())
        .sum::<usize>();
    let (short, long) = (&short[prefix..], &long[prefix..]);
    let suffix = short
        .chars()
        .rev()
        .zip(long.chars().rev())
        .take_while(|(x, y)| x == y)
        .map(|(ch, _)| ch.len_utf8())
        .sum::<usize>();
    let short: Vec<_> = short[..short.len() - suffix].chars().collect();
    let long = &long[..long.len() - suffix];

    // Reuse one edit-distance row, bounded by the shorter differing portion.
    let mut row: Vec<_> = (0..=short.len()).collect();
    for (i, ch) in long.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, &other) in short.iter().enumerate() {
            let above = row[j + 1];
            row[j + 1] = (above + 1)
                .min(row[j] + 1)
                .min(diagonal + usize::from(ch != other));
            diagonal = above;
        }
    }
    1.0 - row[short.len()] as f64 / a_len.max(b_len) as f64
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;
    use crate::config::StorageConfig;
    use crate::sqlite_storage::SqliteStorage;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_resolver_creation() {
        let temp_dir = TempDir::new().unwrap();
        let config = StorageConfig {
            cache_dir: temp_dir.path().join("cache"),
            packages_dir: temp_dir.path().join("packages"),
            max_cache_size: "100MB".to_owned(),
            connection_pool_size: 8,
            fhir_cache_compat: false,
        };

        let storage = Arc::new(SqliteStorage::new(config).await.unwrap());
        let resolver = CanonicalResolver::new(storage).await;

        assert!(resolver.list_canonical_urls().await.is_empty());
    }

    #[tokio::test]
    async fn test_url_not_found() {
        let temp_dir = TempDir::new().unwrap();
        let config = StorageConfig {
            cache_dir: temp_dir.path().join("cache"),
            packages_dir: temp_dir.path().join("packages"),
            max_cache_size: "100MB".to_owned(),
            connection_pool_size: 8,
            fhir_cache_compat: false,
        };

        let storage = Arc::new(SqliteStorage::new(config).await.unwrap());
        let resolver = CanonicalResolver::new(storage).await;

        let result = resolver.resolve("http://example.com/missing").await;
        assert!(result.is_err());
    }
}

#[cfg(test)]
mod similarity_tests {
    use super::{calculate_similarity, fallback_base};
    use crate::domain::looks_like_version;

    #[test]
    fn detect_only_a_final_version_path() {
        for version in ["1.0.0", "v1.0.0", "2.1", "v2", "1.2.3-rc.1"] {
            assert!(looks_like_version(version), "{version}");
        }
        for name in ["patient", "v", "v1child", "1.2/child", "1..0"] {
            assert!(!looks_like_version(name), "{name}");
        }
        assert_eq!(
            fallback_base("http://host/v2/a%20b/v1.0"),
            Some("http://host/v2/a%20b")
        );
        assert!(fallback_base("http://host/v2/a?rev=1.0").is_none());
        assert!(fallback_base("urn:example:1.0").is_none());
    }

    #[test]
    fn compare_by_character_and_normalize_by_the_full_input() {
        for (a, b, expected) in [
            ("", "", 1.0),
            ("", "example", 0.0),
            ("同1", "同2", 0.5),
            ("患者", "病人", 0.0),
            ("école", "éco🙂le", 5.0 / 6.0),
            ("kitten", "sitting", 4.0 / 7.0),
            ("urn:abc:x", "urn:abd:x", 8.0 / 9.0),
        ] {
            assert!(
                (calculate_similarity(a, b) - expected).abs() < f64::EPSILON,
                "{a} / {b}"
            );
            assert_eq!(calculate_similarity(a, b), calculate_similarity(b, a));
        }
    }
}
