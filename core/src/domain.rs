//! Domain types: canonical URLs, versions, and storage-agnostic data
//! structures.
//!
//! Field-level docs are intentionally kept terse on these data carriers;
//! `missing_docs` is allowed at module scope.

#![allow(missing_docs)]

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Normalized canonical URL newtype.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CanonicalUrl(String);

impl CanonicalUrl {
    /// Parse and normalize a canonical URL string.
    /// - Lowercase host
    /// - Remove trailing slash (except root)
    /// - Preserve percent-encoding
    #[allow(clippy::result_unit_err)]
    pub fn parse(s: &str) -> Result<Self, ()> {
        match url::Url::parse(s) {
            Ok(mut u) => {
                if let Some(host) = u.host_str() {
                    let _ = u.set_host(Some(&host.to_ascii_lowercase()));
                }
                // Normalize path: drop trailing slash unless root
                let mut path = u.path().to_string();
                if path.len() > 1 && path.ends_with('/') {
                    path.pop();
                    u.set_path(&path);
                }
                Ok(Self(u.to_string()))
            }
            Err(_) => Err(()),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<CanonicalUrl> for String {
    fn from(c: CanonicalUrl) -> Self {
        c.0
    }
}

/// Package/resource version represented using semver when possible, preserving original.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PackageVersion {
    pub original: String,
    #[serde(skip)]
    pub semver: Option<semver::Version>,
}

impl PackageVersion {
    pub fn parse(s: &str) -> Self {
        let trimmed = s.trim_start_matches('v');
        let semver = semver::Version::parse(trimmed).ok();
        Self {
            original: s.to_string(),
            semver,
        }
    }
}

impl PartialOrd for PackageVersion {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PackageVersion {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (&self.semver, &other.semver) {
            (Some(a), Some(b)) => a.cmp(b),
            _ => self.original.cmp(&other.original),
        }
    }
}

/// Canonical with optional version using `url|version` syntax.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CanonicalWithVersion {
    pub canonical: String,
    pub version: Option<PackageVersion>,
}

impl CanonicalWithVersion {
    pub fn parse(input: &str) -> Self {
        if let Some((u, v)) = input.split_once('|') {
            let canonical = CanonicalUrl::parse(u)
                .map(|c| c.0)
                .unwrap_or_else(|_| u.trim().to_string());
            let version =
                Some(PackageVersion::parse(v.trim())).filter(|pv| !pv.original.is_empty());
            Self { canonical, version }
        } else {
            let canonical = CanonicalUrl::parse(input)
                .map(|c| c.0)
                .unwrap_or_else(|_| input.trim().to_string());
            Self {
                canonical,
                version: None,
            }
        }
    }
}

/// FHIR spec version family
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FhirVersion {
    R4,
    R4B,
    R5,
    Other(String),
}

impl FhirVersion {
    pub fn parse(s: &str) -> Self {
        let lower = s.trim().to_ascii_lowercase();
        match lower.as_str() {
            "r4" | "4.0.1" | "4.0.0" => FhirVersion::R4,
            "r4b" | "4.3.0" => FhirVersion::R4B,
            "r5" | "5.0.0" | "5.0.1" => FhirVersion::R5,
            other => FhirVersion::Other(other.to_string()),
        }
    }
}

// ============================================================================
// Storage-Agnostic Data Structures
// ============================================================================
// These structures are decoupled from any specific storage implementation
// (SQLite, PostgreSQL, etc.) and can be used across different storage backends.

/// SD flavors (StructureDefinition subtypes) - same as fhir-package-loader
pub const SD_FLAVORS: &[&str] = &["Extension", "Profile", "Type", "Resource", "Logical"];

/// Resource index returned from queries - extended with SD-specific fields.
///
/// This structure is storage-agnostic and can be used with any storage backend.
/// It contains all metadata needed to identify and locate a FHIR resource.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceIndex {
    pub canonical_url: String,
    pub resource_type: String,
    pub package_name: String,
    pub package_version: String,
    pub fhir_version: String,
    pub file_path: PathBuf,
    // Core metadata
    pub id: Option<String>,
    pub name: Option<String>,
    pub version: Option<String>,
    // StructureDefinition specific fields (following fhir-package-loader)
    pub sd_kind: Option<String>,
    pub sd_derivation: Option<String>,
    pub sd_type: Option<String>,
    pub sd_base_definition: Option<String>,
    pub sd_abstract: Option<bool>,
    pub sd_impose_profiles: Option<Vec<String>>,
    pub sd_characteristics: Option<Vec<String>>,
    pub sd_flavor: Option<String>,
}

/// Match a single numeric or semantic version segment at the end of a path.
pub(crate) fn looks_like_version(segment: &str) -> bool {
    let value = segment.strip_prefix('v').unwrap_or(segment);
    if value.is_empty() {
        return false;
    }
    if value.contains(['-', '+']) {
        return semver::Version::parse(value).is_ok();
    }
    (segment.starts_with('v') || value.contains('.'))
        && value
            .split('.')
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
}

impl ResourceIndex {
    /// A canonical itself or its directly versioned path. A raw prefix query
    /// also returns siblings, nested resources and case-insensitive matches.
    pub(crate) fn matches_base(&self, base: &str) -> bool {
        self.canonical_url == base
            || self
                .canonical_url
                .strip_prefix(base.trim_end_matches('/'))
                .and_then(|tail| tail.strip_prefix('/'))
                .is_some_and(looks_like_version)
    }

    /// Compare candidates after filtering the FHIR release and package priority.
    /// Storage adapters should prefer the greater candidate. The business version
    /// takes precedence over the package version, then canonical URL and package
    /// name break ties. Two semantic versions use SemVer ordering. Mixed
    /// formats compare the dotted version before any suffix first, with
    /// numeric segments compared as numbers. For identical cores a valid
    /// SemVer takes precedence over a nonstandard suffix.
    pub fn compare_version(&self, other: &Self) -> std::cmp::Ordering {
        compare_versions(self.version.as_deref(), other.version.as_deref())
            .then_with(|| {
                compare_versions(Some(&self.package_version), Some(&other.package_version))
            })
            .then_with(|| self.canonical_url.cmp(&other.canonical_url))
            .then_with(|| self.package_name.cmp(&other.package_name))
    }
}

/// All SemVer variants of the same major.minor.patch must compare the
/// same way against any non-SemVer. Otherwise the winning resource can
/// depend on the order in which a storage backend returns the rows.
fn compare_versions(a: Option<&str>, b: Option<&str>) -> std::cmp::Ordering {
    let a = a.unwrap_or("");
    let b = b.unwrap_or("");
    if a == b {
        return std::cmp::Ordering::Equal;
    }
    fn normalize(version: &str) -> &str {
        let stripped = version.trim_start_matches('v');
        if stripped.as_bytes().first().is_some_and(u8::is_ascii_digit) {
            stripped
        } else {
            version
        }
    }
    let (a, b) = (normalize(a), normalize(b));
    let va = semver::Version::parse(a);
    let vb = semver::Version::parse(b);
    if let (Ok(va), Ok(vb)) = (&va, &vb) {
        return va.cmp(vb);
    }
    fn segments(version: &str) -> impl Iterator<Item = (Option<u64>, &str)> {
        version
            .split(['.', '-', '+'])
            .map(|part| (part.parse().ok(), part))
    }
    fn core(version: &str) -> &str {
        version
            .split_once(['-', '+'])
            .map_or(version, |(base, _)| base)
    }
    segments(core(a))
        .cmp(segments(core(b)))
        .then_with(|| va.is_ok().cmp(&vb.is_ok()))
        .then_with(|| segments(a).cmp(segments(b)))
        .then_with(|| a.cmp(b))
}

/// Legacy metadata struct for backward compatibility during migration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceMetadata {
    pub id: String,
    pub name: Option<String>,
    pub version: Option<String>,
    pub status: Option<String>,
    pub date: Option<String>,
    pub publisher: Option<String>,
}

/// Package information returned from storage queries.
///
/// This structure is storage-agnostic and represents installed package metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PackageInfo {
    pub name: String,
    pub version: String,
    pub fhir_version: String,
    pub installed_at: DateTime<Utc>,
    pub resource_count: usize,
}
