//! Unit tests for resolver module

use octofhir_canonical_manager::StorageConfig;
use octofhir_canonical_manager::package::{ExtractedPackage, FhirResource, PackageManifest};
use octofhir_canonical_manager::resolver::{
    CanonicalResolver, ResolutionConfig, ResolutionPath, VersionPreference,
};
use octofhir_canonical_manager::sqlite_storage::SqliteStorage;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tempfile::TempDir;

use crate::common::setup_test_env;

/// Test resolver creation
#[tokio::test]
async fn test_resolver_creation() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = Arc::new(SqliteStorage::new(config).await.unwrap());
    let resolver = CanonicalResolver::new(storage.clone()).await;

    // Test default configuration
    assert!(resolver.list_canonical_urls().await.is_empty());

    // Test with custom configuration
    let custom_config = ResolutionConfig {
        package_priorities: vec!["hl7.fhir.r4.core".to_string()],
        version_preference: VersionPreference::Latest,
        fuzzy_matching_threshold: 0.9,
        enable_fuzzy_matching: false,
        #[cfg(feature = "fuzzy-search")]
        fuzzy_max_candidates: 200,
    };

    let custom_resolver = CanonicalResolver::with_config(storage, custom_config).await;
    assert!(custom_resolver.list_canonical_urls().await.is_empty());
}

/// Test exact canonical URL resolution
#[tokio::test]
async fn test_exact_canonical_resolution() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = SqliteStorage::new(config).await.unwrap();
    let extracted_package = create_test_extracted_package(&temp_dir);
    storage.add_package(extracted_package).await.unwrap();

    let storage = Arc::new(storage);
    let resolver = CanonicalResolver::new(storage).await;

    // Test exact match resolution
    let result = resolver
        .resolve("http://example.com/StructureDefinition/test-patient")
        .await;
    assert!(result.is_ok());

    let resolved = result.unwrap();
    assert_eq!(
        resolved.canonical_url,
        "http://example.com/StructureDefinition/test-patient"
    );
    assert_eq!(resolved.resource.resource_type, "StructureDefinition");
    assert_eq!(resolved.resource.id, "test-patient");
    assert_eq!(resolved.package_info.name, "test.package");
    assert_eq!(resolved.package_info.version, "1.0.0");
    assert_eq!(resolved.metadata.status.as_deref(), Some("active"));
    assert_eq!(
        resolved.metadata.publisher.as_deref(),
        Some("Example Group")
    );
    assert_eq!(resolved.metadata.date.as_deref(), Some("2024-02-29"));

    let codes = resolver
        .resolve("http://example.com/ValueSet/test-codes")
        .await
        .unwrap();
    assert_eq!(codes.metadata.status.as_deref(), Some("active"));
    assert!(codes.metadata.publisher.is_none());
    assert!(codes.metadata.date.is_none());

    // Check resolution path
    match resolved.resolution_path {
        ResolutionPath::ExactMatch => (),
        _ => panic!("Expected exact match resolution path"),
    }
}

/// Test canonical URL not found
#[tokio::test]
async fn test_canonical_url_not_found() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = Arc::new(SqliteStorage::new(config).await.unwrap());
    let resolver = CanonicalResolver::new(storage).await;

    // Test non-existent URL
    let result = resolver
        .resolve("http://example.com/missing/resource")
        .await;
    assert!(result.is_err());
}

/// Test version fallback resolution
#[tokio::test]
async fn test_version_fallback_resolution() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = SqliteStorage::new(config).await.unwrap();

    // Create a resource with versioned URL
    let versioned_package = create_versioned_extracted_package(&temp_dir);
    storage.add_package(versioned_package).await.unwrap();

    let storage = Arc::new(storage);
    let resolver = CanonicalResolver::new(storage).await;

    let base = "http://example.com/StructureDefinition/test-patient";
    let resolved = resolver.resolve(base).await.unwrap();
    let ResolutionPath::VersionFallback {
        requested,
        resolved: selected,
    } = resolved.resolution_path
    else {
        panic!("Expected version fallback resolution path");
    };
    assert_eq!(requested, base);
    assert_eq!(selected, format!("{base}/1.0.0"));
}

/// Test resolution with specific version
#[tokio::test]
async fn test_resolution_with_specific_version() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = SqliteStorage::new(config).await.unwrap();

    let package_v1 = create_test_extracted_package(&temp_dir);

    storage.add_package(package_v1).await.unwrap();

    let storage = Arc::new(storage);
    let resolver = CanonicalResolver::new(storage).await;

    // Test resolving specific version
    let result = resolver
        .resolve_with_version(
            "http://example.com/StructureDefinition/test-patient",
            "1.0.0",
        )
        .await;

    let resolved = result.unwrap();
    assert_eq!(resolved.resource.id, "test-patient");
    assert_eq!(resolved.resource.version.as_deref(), Some("1.0.0"));
}

/// Test batch resolution
#[tokio::test]
async fn test_batch_resolution() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = SqliteStorage::new(config).await.unwrap();
    let extracted_package = create_test_extracted_package(&temp_dir);
    storage.add_package(extracted_package).await.unwrap();

    let storage = Arc::new(storage);
    let resolver = CanonicalResolver::new(storage).await;

    // Test batch resolution with mixed success/failure
    let urls = vec![
        "http://example.com/StructureDefinition/test-patient".to_string(),
        "http://example.com/ValueSet/test-codes".to_string(),
        "http://example.com/missing/resource".to_string(),
    ];

    let result = resolver.batch_resolve(&urls).await;
    assert!(result.is_ok());

    let resolved_resources = result.unwrap();
    assert!(resolved_resources.len() >= 2); // At least 2 successful resolutions

    // Test batch resolution with all failures
    let failing_urls = vec![
        "http://example.com/missing1".to_string(),
        "http://example.com/missing2".to_string(),
    ];

    let failing_result = resolver.batch_resolve(&failing_urls).await;
    assert!(failing_result.is_err());
}

/// Test fuzzy matching
#[tokio::test]
async fn test_fuzzy_matching() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = SqliteStorage::new(config).await.unwrap();
    let extracted_package = create_test_extracted_package(&temp_dir);
    storage.add_package(extracted_package).await.unwrap();

    let storage = Arc::new(storage);

    // Create resolver with fuzzy matching enabled
    let fuzzy_config = ResolutionConfig {
        package_priorities: vec![],
        version_preference: VersionPreference::Latest,
        fuzzy_matching_threshold: 0.7,
        enable_fuzzy_matching: true,
        #[cfg(feature = "fuzzy-search")]
        fuzzy_max_candidates: 200,
    };

    let resolver = CanonicalResolver::with_config(storage, fuzzy_config).await;

    // Test fuzzy matching with slight URL differences
    let result = resolver
        .resolve("http://example.com/StructureDefinition/test-patien")
        .await; // Missing 't'

    if let Ok(resolved) = result {
        match resolved.resolution_path {
            ResolutionPath::FuzzyMatch { similarity } => {
                assert!(similarity > 0.7);
                assert!(similarity < 1.0);
            }
            _ => panic!("Expected fuzzy match resolution path"),
        }
    }
}

/// Test fuzzy matching disabled
#[tokio::test]
async fn test_fuzzy_matching_disabled() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = SqliteStorage::new(config).await.unwrap();
    let extracted_package = create_test_extracted_package(&temp_dir);
    storage.add_package(extracted_package).await.unwrap();

    let storage = Arc::new(storage);

    // Create resolver with fuzzy matching disabled
    let strict_config = ResolutionConfig {
        package_priorities: vec![],
        version_preference: VersionPreference::Latest,
        fuzzy_matching_threshold: 0.7,
        enable_fuzzy_matching: false,
        #[cfg(feature = "fuzzy-search")]
        fuzzy_max_candidates: 200,
    };

    let resolver = CanonicalResolver::with_config(storage, strict_config).await;

    // Test that fuzzy matching doesn't work when disabled
    let result = resolver
        .resolve("http://example.com/StructureDefinition/test-patien")
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn version_fallback_stays_with_the_requested_resource_and_orders_numerically() {
    let dir = setup_test_env();
    let storage = Arc::new(
        SqliteStorage::new(StorageConfig {
            cache_dir: dir.path().join("cache"),
            packages_dir: dir.path().join("packages"),
            max_cache_size: "100MB".to_string(),
            connection_pool_size: 2,
            fhir_cache_compat: false,
        })
        .await
        .unwrap(),
    );
    let base = "http://example.com/v2/ValueSet/codes";
    for (name, url, version) in [
        (
            "other",
            "http://example.com/v1/ValueSet/codes/9.0.0",
            "9.0.0",
        ),
        (
            "sibling",
            "http://example.com/v2/ValueSet/codes-long",
            "9.1.0",
        ),
        (
            "child",
            "http://example.com/v2/ValueSet/codes/children",
            "9.2.0",
        ),
        (
            "nested",
            "http://example.com/v2/ValueSet/codes/3.1.0/child",
            "9.3.0",
        ),
        ("old", "http://example.com/v2/ValueSet/codes/1.9.0", "1.9.0"),
        (
            "new",
            "http://example.com/v2/ValueSet/codes/v1.10.0",
            "1.10.0",
        ),
    ] {
        storage
            .add_package(value_set_package(&dir, name, url, version))
            .await
            .unwrap();
    }
    let resolver = CanonicalResolver::new(storage.clone()).await;
    assert_eq!(
        storage
            .find_latest_by_base_url(base)
            .await
            .unwrap()
            .unwrap()
            .package_name,
        "new"
    );
    let fallback = resolver.resolve(&format!("{base}/1.2.0")).await.unwrap();
    assert_eq!(fallback.package_info.name, "new");
    assert_eq!(
        resolver
            .resolve_with_fhir_version(base, "4.0.1")
            .await
            .unwrap()
            .package_info
            .name,
        "new"
    );
    assert!(
        resolver
            .resolve("http://example.com/v2/ValueSet/absent/1.0.0")
            .await
            .is_err()
    );
    for version in ["9.1.0", "9.2.0", "9.3.0"] {
        let pin = format!("{base}|{version}");
        assert!(resolver.resolve(&pin).await.is_err());
        assert!(
            resolver
                .resolve_with_fhir_version(&pin, "4.0.1")
                .await
                .is_err()
        );
        assert!(resolver.resolve_with_version(base, version).await.is_err());
    }
    let strict = CanonicalResolver::with_config(
        storage,
        ResolutionConfig {
            version_preference: VersionPreference::Exact,
            ..Default::default()
        },
    )
    .await;
    assert!(strict.resolve(&format!("{base}/1.2.0")).await.is_err());
    assert!(strict.resolve(&format!("{base}|1.10")).await.is_err());
    assert!(strict.resolve(&format!("{base}|1.10.0")).await.is_ok());
}

/// Test listing canonical URLs
#[tokio::test]
async fn test_list_canonical_urls() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = SqliteStorage::new(config).await.unwrap();
    let extracted_package = create_test_extracted_package(&temp_dir);
    storage.add_package(extracted_package).await.unwrap();

    let storage = Arc::new(storage);
    let resolver = CanonicalResolver::new(storage).await;

    let urls = resolver.list_canonical_urls().await;
    assert_eq!(urls.len(), 2);
    assert!(urls.contains(&"http://example.com/StructureDefinition/test-patient".to_string()));
    assert!(urls.contains(&"http://example.com/ValueSet/test-codes".to_string()));
}

/// Helper function to create a test extracted package
fn create_test_extracted_package(temp_dir: &TempDir) -> ExtractedPackage {
    // Create test resources
    let structure_def = json!({
        "resourceType": "StructureDefinition",
        "id": "test-patient",
        "url": "http://example.com/StructureDefinition/test-patient",
        "name": "TestPatient",
        "status": "active",
        "publisher": "Example Group",
        "date": "2024-02-29",
        "kind": "resource",
        "abstract": false,
        "type": "Patient",
        "baseDefinition": "http://hl7.org/fhir/StructureDefinition/Patient"
    });

    let value_set = json!({
        "resourceType": "ValueSet",
        "id": "test-codes",
        "url": "http://example.com/ValueSet/test-codes",
        "name": "TestCodes",
        "status": "active"
    });

    // Create resource files
    let struct_file = temp_dir
        .path()
        .join("StructureDefinition-test-patient.json");
    let valueset_file = temp_dir.path().join("ValueSet-test-codes.json");

    std::fs::write(
        &struct_file,
        serde_json::to_string_pretty(&structure_def).unwrap(),
    )
    .unwrap();
    std::fs::write(
        &valueset_file,
        serde_json::to_string_pretty(&value_set).unwrap(),
    )
    .unwrap();

    let resources = vec![
        FhirResource {
            resource_type: "StructureDefinition".to_string(),
            id: "test-patient".to_string(),
            url: Some("http://example.com/StructureDefinition/test-patient".to_string()),
            version: Some("1.0.0".to_string()),
            content: structure_def,
            file_path: struct_file,
        },
        FhirResource {
            resource_type: "ValueSet".to_string(),
            id: "test-codes".to_string(),
            url: Some("http://example.com/ValueSet/test-codes".to_string()),
            version: Some("1.0.0".to_string()),
            content: value_set,
            file_path: valueset_file,
        },
    ];

    let manifest = PackageManifest {
        name: "test.package".to_string(),
        version: "1.0.0".to_string(),
        description: Some("Test package".to_string()),
        fhir_versions: Some(vec!["4.0.1".to_string()]),
        dependencies: HashMap::new(),
        canonical: Some("http://example.com/test-package".to_string()),
        jurisdiction: None,
        package_type: None,
        title: None,
    };

    ExtractedPackage {
        name: "test.package".to_string(),
        version: "1.0.0".to_string(),
        manifest,
        resources,
        extraction_path: temp_dir.path().to_path_buf(),
        raw_bytes: std::collections::HashMap::new(),
    }
}

/// Helper function to create a versioned test extracted package
fn create_versioned_extracted_package(temp_dir: &TempDir) -> ExtractedPackage {
    // Create test resources with versioned URLs
    let structure_def = json!({
        "resourceType": "StructureDefinition",
        "id": "test-patient",
        "url": "http://example.com/StructureDefinition/test-patient/1.0.0",
        "name": "TestPatient",
        "status": "active",
        "kind": "resource",
        "abstract": false,
        "type": "Patient",
        "baseDefinition": "http://hl7.org/fhir/StructureDefinition/Patient"
    });

    // Create resource file
    let struct_file = temp_dir
        .path()
        .join("StructureDefinition-versioned-test-patient.json");
    std::fs::write(
        &struct_file,
        serde_json::to_string_pretty(&structure_def).unwrap(),
    )
    .unwrap();

    let resources = vec![FhirResource {
        resource_type: "StructureDefinition".to_string(),
        id: "test-patient".to_string(),
        url: Some("http://example.com/StructureDefinition/test-patient/1.0.0".to_string()),
        version: Some("1.0.0".to_string()),
        content: structure_def,
        file_path: struct_file,
    }];

    let manifest = PackageManifest {
        name: "versioned.package".to_string(),
        version: "1.0.0".to_string(),
        description: Some("Versioned test package".to_string()),
        fhir_versions: Some(vec!["4.0.1".to_string()]),
        dependencies: HashMap::new(),
        canonical: Some("http://example.com/versioned-package".to_string()),
        jurisdiction: None,
        package_type: None,
        title: None,
    };

    ExtractedPackage {
        name: "versioned.package".to_string(),
        version: "1.0.0".to_string(),
        manifest,
        resources,
        extraction_path: temp_dir.path().to_path_buf(),
        raw_bytes: std::collections::HashMap::new(),
    }
}

/// A package with one ValueSet `url` at `version`.
fn value_set_package(
    temp_dir: &TempDir,
    package: &str,
    url: &str,
    version: &str,
) -> ExtractedPackage {
    let id = format!("{package}-vs");
    let content = json!({
        "resourceType": "ValueSet", "id": id, "url": url, "version": version, "status": "active"
    });
    let file = temp_dir.path().join(format!("ValueSet-{id}.json"));
    std::fs::write(&file, serde_json::to_string_pretty(&content).unwrap()).unwrap();
    let manifest = PackageManifest {
        name: package.to_string(),
        version: "1.0.0".to_string(),
        description: None,
        fhir_versions: Some(vec!["4.0.1".to_string()]),
        dependencies: HashMap::new(),
        canonical: None,
        jurisdiction: None,
        package_type: None,
        title: None,
    };
    ExtractedPackage {
        name: package.to_string(),
        version: "1.0.0".to_string(),
        manifest,
        resources: vec![FhirResource {
            resource_type: "ValueSet".to_string(),
            id,
            url: Some(url.to_string()),
            version: Some(version.to_string()),
            content,
            file_path: file,
        }],
        extraction_path: temp_dir.path().to_path_buf(),
        raw_bytes: HashMap::new(),
    }
}

/// `url|version` resolves to that version of that URL, or fails: never to
/// another installed version, nor to a URL that only shares the prefix.
#[tokio::test]
async fn test_pinned_version_is_honored() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };
    let storage = SqliteStorage::new(config).await.unwrap();
    let url = "http://example.com/ValueSet/codes";
    for (package, package_url, version) in [
        ("first.package", url, "1.0.0"),
        ("second.package", url, "2.0.0"),
        ("extended.package", url, "4.0.0.1"),
        ("preview.package", url, "5.0.0-beta.2"),
        (
            "sibling.package",
            "http://example.com/ValueSet/codes-extra",
            "3.0.0",
        ),
    ] {
        storage
            .add_package(value_set_package(&temp_dir, package, package_url, version))
            .await
            .unwrap();
    }
    let resolver = CanonicalResolver::new(Arc::new(storage)).await;

    for version in ["1.0.0", "2.0.0"] {
        let resolved = resolver.resolve(&format!("{url}|{version}")).await.unwrap();
        assert_eq!(resolved.resource.version.as_deref(), Some(version));
        assert_eq!(resolved.resource.content["url"], url);
    }
    // A partial version matches its most recent completion.
    let resolved = resolver.resolve(&format!("{url}|2")).await.unwrap();
    assert_eq!(resolved.resource.version.as_deref(), Some("2.0.0"));
    // A complete SemVer pin must not expand into a longer dotted version.
    for version in ["4.0.0", "5.0.0-beta"] {
        let pin = format!("{url}|{version}");
        assert!(resolver.resolve(&pin).await.is_err(), "{pin}");
        assert!(
            resolver
                .resolve_with_fhir_version(&pin, "4.0.1")
                .await
                .is_err(),
            "{pin}"
        );
    }
    for version in ["4.0.0.1", "5.0.0-beta.2"] {
        let resolved = resolver.resolve(&format!("{url}|{version}")).await.unwrap();
        assert_eq!(resolved.resource.version.as_deref(), Some(version));
    }
    // Neither a missing version nor the sibling's version resolves.
    assert!(resolver.resolve(&format!("{url}|9.9.9")).await.is_err());
    assert!(resolver.resolve(&format!("{url}|3.0.0")).await.is_err());
    assert!(resolver.resolve_with_version(url, "3.0.0").await.is_err());
    assert_eq!(
        resolver
            .resolve_with_version(url, "1.0.0")
            .await
            .unwrap()
            .resource
            .version
            .as_deref(),
        Some("1.0.0")
    );
}

#[tokio::test]
async fn fhir_version_filter_respects_a_pinned_business_version_and_url_boundary() {
    let dir = setup_test_env();
    let storage = SqliteStorage::new(StorageConfig {
        cache_dir: dir.path().join("cache"),
        packages_dir: dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 2,
        fhir_cache_compat: false,
    })
    .await
    .unwrap();
    let url = "http://example.com/ValueSet/codes";
    for (name, canonical, version, fhir) in [
        ("first.ig", url, "1.0.0", "4.0.1"),
        ("second.ig", url, "2.0.0", "4.0.1"),
        ("third.ig", url, "3.0.0", "5.0.0"),
        (
            "sibling.ig",
            "http://example.com/ValueSet/codes-extra",
            "4.0.0",
            "4.0.1",
        ),
    ] {
        let mut package = value_set_package(&dir, name, canonical, version);
        package.manifest.fhir_versions = Some(vec![fhir.into()]);
        storage.add_package(package).await.unwrap();
    }
    let resolver = CanonicalResolver::new(Arc::new(storage)).await;
    for (version, fhir, expected) in [
        ("1.0.0", "4.0.1", "1.0.0"),
        ("2", "4.0.1", "2.0.0"),
        ("3.0.0", "5.0.0", "3.0.0"),
    ] {
        let result = resolver
            .resolve_with_fhir_version(&format!("{url}|{version}"), fhir)
            .await
            .unwrap();
        assert_eq!(result.resource.version.as_deref(), Some(expected));
        assert_eq!(result.package_info.fhir_version, fhir);
    }
    for (version, fhir) in [
        ("3.0.0", "4.0.1"),
        ("4.0.0", "4.0.1"),
        ("1.0.0", "5.0.0"),
        ("99", "4.0.1"),
    ] {
        let canonical = format!("{url}|{version}");
        assert!(
            resolver
                .resolve_with_fhir_version(&canonical, fhir)
                .await
                .is_err(),
            "{canonical} under {fhir}"
        );
    }
    assert!(
        resolver
            .resolve_with_fhir_version("http://example.com/ValueSet/code", "4.0.1")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn pinned_resolution_reads_the_matching_blob_inside_a_multi_version_package() {
    let dir = setup_test_env();
    let storage = SqliteStorage::new(StorageConfig {
        cache_dir: dir.path().join("cache"),
        packages_dir: dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 2,
        fhir_cache_compat: false,
    })
    .await
    .unwrap();
    let canonical = "http://example.org/ValueSet/versions";
    let mut package = value_set_package(&dir, "one.ig", canonical, "1.0.0");
    let other = value_set_package(&dir, "two.ig", canonical, "2.0.0");
    package.resources.extend(other.resources);
    storage.add_package(package).await.unwrap();
    let resolver = CanonicalResolver::new(Arc::new(storage)).await;
    for version in ["1.0.0", "2.0.0"] {
        let hit = resolver
            .resolve(&format!("{canonical}|{version}"))
            .await
            .unwrap();
        assert_eq!(hit.resource.version.as_deref(), Some(version));
        assert_eq!(hit.resource.content["version"], version);
        assert_eq!(hit.resource.content["id"], hit.resource.id);
    }
}

#[tokio::test]
async fn exact_lookup_prefers_the_latest_business_version_within_priority_and_release() {
    let dir = setup_test_env();
    let storage = Arc::new(
        SqliteStorage::new(StorageConfig {
            cache_dir: dir.path().join("cache"),
            packages_dir: dir.path().join("packages"),
            max_cache_size: "100MB".into(),
            connection_pool_size: 2,
            fhir_cache_compat: false,
        })
        .await
        .unwrap(),
    );
    let url = "http://example.com/ValueSet/codes";
    for (name, version, release) in [
        ("old.pkg", "1.9.0", "4.0.1"),
        ("future.pkg", "2.0.0", "5.0.0"),
        ("new.pkg", "1.10.0", "4.0.1"),
        ("rc.pkg", "1.10.0-rc.1", "4.0.1"),
    ] {
        let mut pkg = value_set_package(&dir, name, url, version);
        pkg.manifest.fhir_versions = Some(vec![release.into()]);
        storage.add_package(pkg).await.unwrap();
    }
    let resolver = CanonicalResolver::new(storage.clone()).await;
    assert_eq!(
        resolver.resolve(url).await.unwrap().package_info.name,
        "future.pkg"
    );
    assert_eq!(
        resolver
            .resolve_with_fhir_version(url, "4.0.1")
            .await
            .unwrap()
            .package_info
            .name,
        "new.pkg"
    );
    assert_eq!(
        resolver
            .resolve_with_fhir_version(url, "5.0.0")
            .await
            .unwrap()
            .package_info
            .name,
        "future.pkg"
    );
    storage
        .set_package_priority("old.pkg", "1.0.0", 100)
        .await
        .unwrap();
    assert_eq!(
        resolver.resolve(url).await.unwrap().package_info.name,
        "old.pkg"
    );
    assert_eq!(
        resolver
            .resolve_with_fhir_version(url, "4.0.1")
            .await
            .unwrap()
            .package_info
            .name,
        "old.pkg"
    );
    assert_eq!(
        resolver
            .resolve_with_fhir_version(url, "5.0.0")
            .await
            .unwrap()
            .package_info
            .name,
        "future.pkg"
    );
    let pinned = resolver.resolve(&format!("{url}|1.10.0")).await.unwrap();
    assert_eq!(pinned.package_info.name, "new.pkg");
}

#[tokio::test]
async fn configured_package_priority_breaks_ties_only_after_filtering_release_and_pin() {
    let dir = setup_test_env();
    let storage = Arc::new(
        SqliteStorage::new(StorageConfig {
            cache_dir: dir.path().join("cache"),
            packages_dir: dir.path().join("packages"),
            max_cache_size: "100MB".into(),
            connection_pool_size: 2,
            fhir_cache_compat: false,
        })
        .await
        .unwrap(),
    );
    let url = "http://example.com/ValueSet/shared";
    for (name, version, release) in [
        ("common.pkg", "1.0.0", "4.0.1"),
        ("local.pkg", "1.0.0", "4.0.1"),
        ("next.pkg", "1.10.0", "4.0.1"),
        ("next.release", "2.0.0", "5.0.0"),
    ] {
        let mut pkg = value_set_package(&dir, name, url, version);
        pkg.manifest.fhir_versions = Some(vec![release.into()]);
        storage.add_package(pkg).await.unwrap();
    }
    let resolver = CanonicalResolver::with_config(
        storage,
        ResolutionConfig {
            package_priorities: vec!["local.pkg".into(), "next.release".into(), "next.pkg".into()],
            version_preference: VersionPreference::Compatible,
            ..Default::default()
        },
    )
    .await;
    let pin = format!("{url}|1.0.0");
    for answer in [
        resolver.resolve(url).await,
        resolver.resolve(&pin).await,
        resolver.resolve_with_version(url, "1.0.0").await,
        resolver.resolve_with_fhir_version(url, "4.0.1").await,
        resolver.resolve_with_fhir_version(&pin, "4.0.1").await,
        resolver.resolve(&format!("{url}/9.0.0")).await,
    ] {
        assert_eq!(answer.unwrap().package_info.name, "local.pkg");
    }
    let release = resolver
        .resolve_with_fhir_version(url, "5.0.0")
        .await
        .unwrap();
    assert_eq!(release.package_info.name, "next.release");
    assert!(
        resolver
            .resolve_with_fhir_version(&pin, "5.0.0")
            .await
            .is_err()
    );
    for business_version in ["1.10.0", "1.0.9"] {
        let resolved = resolver
            .resolve(&format!("{url}|{business_version}"))
            .await
            .unwrap();
        assert_eq!(resolved.package_info.name, "next.pkg");
    }
}

#[tokio::test]
async fn prefix_reads_match_literal_case_sensitive_unicode_paths() {
    let dir = setup_test_env();
    let storage = SqliteStorage::new(StorageConfig {
        cache_dir: dir.path().join("cache"),
        packages_dir: dir.path().join("packages"),
        max_cache_size: "100MB".into(),
        connection_pool_size: 2,
        fhir_cache_compat: false,
    })
    .await
    .unwrap();
    let stem = "https://example.org/ValueSet/Δ_A%25[*]?v=";
    for (name, canonical) in [
        ("first", format!("{stem}1")),
        ("second", format!("{stem}2")),
        ("case", stem.replace("_A", "_a")),
        ("wildcard", stem.replace("_A%25", "xA/")),
        ("neighbor", "https://example.org/ValueSet/Я".to_owned()),
    ] {
        storage
            .add_package(value_set_package(&dir, name, &canonical, "1.0.0"))
            .await
            .unwrap();
    }
    let mut hits = storage
        .find_by_base_url(stem)
        .await
        .unwrap()
        .into_iter()
        .map(|item| item.package_name)
        .collect::<Vec<_>>();
    hits.sort();
    assert_eq!(hits, ["first", "second"]);
    assert!(
        storage
            .find_by_base_url(&format!("{stem}0"))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn pinned_canonical_wins_over_a_version_path_with_the_same_business_version() {
    let dir = setup_test_env();
    let storage = Arc::new(
        SqliteStorage::new(StorageConfig {
            cache_dir: dir.path().join("cache"),
            packages_dir: dir.path().join("packages"),
            max_cache_size: "100MB".into(),
            connection_pool_size: 2,
            fhir_cache_compat: false,
        })
        .await
        .unwrap(),
    );
    let base = "https://example.org/ValueSet/colors";
    let path = format!("{base}/1.0.0");
    let pin = format!("{base}|1.0.0");
    let resolver = CanonicalResolver::new(storage.clone()).await;
    storage
        .add_package(value_set_package(&dir, "path", &path, "1.0.0"))
        .await
        .unwrap();
    assert_eq!(
        resolver.resolve(&pin).await.unwrap().package_info.name,
        "path"
    );
    let mut legacy = value_set_package(&dir, "legacy", &format!("{base}/2.0.0"), "2.0.0");
    let resource = &mut legacy.resources[0];
    resource.version = None;
    resource.content.as_object_mut().unwrap().remove("version");
    std::fs::write(&resource.file_path, resource.content.to_string()).unwrap();
    storage.add_package(legacy).await.unwrap();
    storage
        .add_package(value_set_package(
            &dir,
            "contradictory",
            &format!("{base}/2.0.0"),
            "3.0.0",
        ))
        .await
        .unwrap();
    assert_eq!(
        resolver
            .resolve_with_version(base, "2.0.0")
            .await
            .unwrap()
            .package_info
            .name,
        "legacy"
    );
    storage
        .add_package(value_set_package(&dir, "canonical", base, "1.0.0"))
        .await
        .unwrap();
    for result in [
        resolver.resolve(&pin).await,
        resolver.resolve_with_fhir_version(&pin, "4.0.1").await,
        resolver.resolve_with_version(base, "1.0.0").await,
    ] {
        let answer = result.unwrap();
        assert_eq!(answer.package_info.name, "canonical");
        assert_eq!(answer.resource.url.as_deref(), Some(base));
    }
    assert_eq!(
        resolver.resolve(&path).await.unwrap().package_info.name,
        "path"
    );
}

#[tokio::test]
async fn name_resolution_ranks_packages_and_versions_without_matching_ids_or_urls() {
    let dir = setup_test_env();
    let storage = Arc::new(
        SqliteStorage::new(StorageConfig {
            cache_dir: dir.path().join("cache"),
            packages_dir: dir.path().join("packages"),
            max_cache_size: "100MB".into(),
            connection_pool_size: 2,
            fhir_cache_compat: false,
        })
        .await
        .unwrap(),
    );
    let base = "https://example.org/ValueSet/colors";
    // The helper uses "<package>-vs" for the logical ID.
    for (pkg, version, name) in [
        ("local", "1.9.0", "Colors-vs"),
        ("upstream", "1.10.0", "Colors-vs"),
        ("colors", "9.0.0", "Kappa"),
    ] {
        let mut package = value_set_package(&dir, pkg, base, version);
        let entry = &mut package.resources[0];
        entry.content["name"] = json!(name);
        std::fs::write(&entry.file_path, entry.content.to_string()).unwrap();
        storage.add_package(package).await.unwrap();
    }
    let resolver = CanonicalResolver::new(storage.clone()).await;
    let latest = resolver.resolve_by_name("COLORS-VS").await.unwrap();
    assert_eq!(latest.package_info.name, "upstream");
    assert_eq!(latest.resource.content["version"], "1.10.0");
    assert!(resolver.resolve_by_name(base).await.is_err());
    // SQLite stores normalized Unicode, including the Kelvin sign.
    assert_eq!(
        resolver
            .resolve_by_name("Kappa")
            .await
            .unwrap()
            .package_info
            .name,
        "colors"
    );
    assert!(resolver.resolve_by_name("local-vs").await.is_err());

    let preferred = CanonicalResolver::with_config(
        storage,
        ResolutionConfig {
            package_priorities: vec!["colors".into(), "local".into()],
            ..Default::default()
        },
    )
    .await;
    let selected = preferred.resolve_by_name("colors-vs").await.unwrap();
    assert_eq!(selected.package_info.name, "local");
    assert_eq!(selected.resource.content["version"], "1.9.0");
}
