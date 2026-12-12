//! Unit tests for storage module

use octofhir_canonical_manager::package::{ExtractedPackage, FhirResource, PackageManifest};
use octofhir_canonical_manager::sqlite_storage::SqliteStorage;
use octofhir_canonical_manager::{StorageConfig, error::Validate};
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use tempfile::TempDir;

use crate::common::setup_test_env;

/// Test indexed storage creation
#[tokio::test]
async fn test_indexed_storage_creation() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = SqliteStorage::new(config).await.unwrap();

    // Verify empty storage
    let packages = storage.list_packages().await.unwrap();
    assert_eq!(packages.len(), 0);

    let cache_entries = storage.get_cache_entries().await;
    assert_eq!(cache_entries.len(), 0);
}

/// Test storage configuration validation
#[test]
fn test_storage_config_validation() {
    let temp_dir = TempDir::new().unwrap();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    // Valid config should pass
    assert!(config.validate().is_ok());

    // Test invalid cache size
    let mut invalid_config = config.clone();
    invalid_config.max_cache_size = "invalid-size".to_string();
    assert!(invalid_config.validate().is_err());

    // Test empty path
    let mut empty_path_config = config.clone();
    empty_path_config.cache_dir = PathBuf::new();
    assert!(empty_path_config.validate().is_err());
}

/// Test package addition to storage
#[tokio::test]
async fn test_add_package_to_storage() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = SqliteStorage::new(config).await.unwrap();

    // Create test package
    let extracted_package = create_test_extracted_package(&temp_dir);

    // Add package
    let result = storage.add_package(extracted_package).await;
    assert!(result.is_ok(), "Package addition should succeed");

    // Verify package is stored
    let packages = storage.list_packages().await.unwrap();
    assert_eq!(packages.len(), 1);
    assert_eq!(packages[0].name, "test.package");
    assert_eq!(packages[0].version, "1.0.0");
    assert_eq!(packages[0].resource_count, 2);

    // Verify resources are indexed
    let cache_entries = storage.get_cache_entries().await;
    assert_eq!(cache_entries.len(), 2); // 2 canonical URLs (no composite keys in SQLite implementation)
    assert!(
        cache_entries
            .iter()
            .any(|r| r.canonical_url == "http://example.com/StructureDefinition/test-patient")
    );
    assert!(
        cache_entries
            .iter()
            .any(|r| r.canonical_url == "http://example.com/ValueSet/test-codes")
    );
}

/// Test canonical URL lookup
#[tokio::test]
async fn test_canonical_url_lookup() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };

    let storage = SqliteStorage::new(config).await.unwrap();

    // Test lookup on empty storage
    let result = storage
        .find_resource("http://example.com/missing")
        .await
        .unwrap();
    assert!(result.is_none());

    // Add package
    let extracted_package = create_test_extracted_package(&temp_dir);
    storage.add_package(extracted_package).await.unwrap();

    // Test successful lookup
    let result = storage
        .find_resource("http://example.com/StructureDefinition/test-patient")
        .await
        .unwrap();
    assert!(result.is_some());

    let resource_index = result.unwrap();
    assert_eq!(
        resource_index.canonical_url,
        "http://example.com/StructureDefinition/test-patient"
    );
    assert_eq!(resource_index.resource_type, "StructureDefinition");
    assert_eq!(resource_index.package_name, "test.package");
    assert_eq!(resource_index.package_version, "1.0.0");
}

/// Test resource content retrieval
#[tokio::test]
async fn test_get_resource_content() {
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

    // Get resource index
    let resource_index = storage
        .find_resource("http://example.com/StructureDefinition/test-patient")
        .await
        .unwrap()
        .unwrap();

    // Get resource content
    let resource = storage.get_resource(&resource_index).await.unwrap();

    assert_eq!(resource.resource_type, "StructureDefinition");
    assert_eq!(resource.id, "test-patient");
    assert_eq!(
        resource.url,
        Some("http://example.com/StructureDefinition/test-patient".to_string())
    );
    assert_eq!(resource.content["resourceType"], "StructureDefinition");
    assert_eq!(resource.content["status"], "active");
}

/// Test search by resource type
#[tokio::test]
async fn test_search_by_type() {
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

    // Search for StructureDefinition resources
    let cache_entries = storage.get_cache_entries().await;
    let structure_defs: Vec<_> = cache_entries
        .iter()
        .filter(|entry| entry.resource_type == "StructureDefinition")
        .collect();
    assert_eq!(structure_defs.len(), 1); // Only canonical URL (no composite keys)
    assert_eq!(structure_defs[0].resource_type, "StructureDefinition");
    assert_eq!(
        structure_defs[0].canonical_url,
        "http://example.com/StructureDefinition/test-patient"
    );

    // Search for ValueSet resources
    let value_sets: Vec<_> = cache_entries
        .iter()
        .filter(|entry| entry.resource_type == "ValueSet")
        .collect();
    assert_eq!(value_sets.len(), 1); // Only canonical URL (no composite keys)
    assert_eq!(value_sets[0].resource_type, "ValueSet");
    assert_eq!(
        value_sets[0].canonical_url,
        "http://example.com/ValueSet/test-codes"
    );

    // Search for non-existent type
    let missing_type: Vec<_> = cache_entries
        .iter()
        .filter(|entry| entry.resource_type == "CodeSystem")
        .collect();
    assert_eq!(missing_type.len(), 0);
}

/// `record_install_provenance` round-trips through `get_install_provenance`.
/// Covers: deps sorted+deduped, SRI string preserved, sha1 optional,
/// fhir_version optional, conflict update overwrites, unknown package errors.
#[tokio::test]
async fn install_provenance_round_trip() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };
    let storage = SqliteStorage::new(config).await.unwrap();

    // Install a package first so provenance has an FK target.
    let pkg = create_test_extracted_package(&temp_dir);
    storage.add_package(pkg.clone()).await.unwrap();
    let pkg_name = pkg.name.clone();
    let pkg_version = pkg.version.clone();

    // Record provenance with duplicate + unsorted dep input.
    storage
        .record_install_provenance(
            &pkg_name,
            &pkg_version,
            "https://packages.fhir.org",
            "https://packages.fhir.org/x/1.0.0",
            "sha512-AAAA",
            Some("sha1-deadbeef"),
            Some("4.0.1"),
            &[
                "z@1".to_string(),
                "a@1".to_string(),
                "a@1".to_string(), // dup
                "b@1".to_string(),
            ],
        )
        .await
        .unwrap();

    let prov = storage
        .get_install_provenance(&pkg_name, &pkg_version)
        .await
        .unwrap()
        .expect("provenance should exist after record");
    assert_eq!(prov.registry_url, "https://packages.fhir.org");
    assert_eq!(prov.resolved_url, "https://packages.fhir.org/x/1.0.0");
    assert_eq!(prov.integrity, "sha512-AAAA");
    assert_eq!(prov.sri_sha1.as_deref(), Some("sha1-deadbeef"));
    assert_eq!(prov.fhir_version.as_deref(), Some("4.0.1"));
    assert_eq!(prov.dependencies, vec!["a@1", "b@1", "z@1"]);

    // Re-record overwrites (ON CONFLICT update).
    storage
        .record_install_provenance(
            &pkg_name,
            &pkg_version,
            "https://other.fhir.org",
            "https://other.fhir.org/x/1.0.0",
            "sha512-BBBB",
            None,
            None,
            &["c@1".to_string()],
        )
        .await
        .unwrap();
    let prov2 = storage
        .get_install_provenance(&pkg_name, &pkg_version)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(prov2.integrity, "sha512-BBBB");
    assert_eq!(prov2.sri_sha1, None);
    assert_eq!(prov2.dependencies, vec!["c@1"]);

    // Lookup of unknown package returns None.
    let none = storage
        .get_install_provenance("does-not-exist", "0.0.0")
        .await
        .unwrap();
    assert!(none.is_none());

    // Recording for unknown package errors out.
    let err = storage
        .record_install_provenance(
            "does-not-exist",
            "0.0.0",
            "u",
            "u",
            "sha512-XX",
            None,
            None,
            &[],
        )
        .await;
    assert!(err.is_err());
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

/// `add_package` routes every resource through the file-level CAS:
/// `resources.content_path` lands inside `<cache>/store/blobs/<aa>/<...>`
/// and `get_resource` reads from that path.
#[tokio::test]
async fn add_package_routes_resources_through_file_cas() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 4,
        fhir_cache_compat: false,
    };
    let storage = SqliteStorage::new(config).await.unwrap();
    let pkg = create_test_extracted_package(&temp_dir);
    storage.add_package(pkg).await.unwrap();

    let idx = storage
        .find_resource("http://example.com/StructureDefinition/test-patient")
        .await
        .unwrap()
        .unwrap();
    let resource = storage.get_resource(&idx).await.unwrap();
    assert_eq!(resource.content["resourceType"], "StructureDefinition");

    // The persisted path lives under the new blob layout, not the
    // legacy `<cache>/resources/<blake3>.json` directory.
    let path_str = idx.file_path.to_string_lossy().into_owned();
    assert!(
        path_str.contains("/store/blobs/"),
        "expected content_path under the blob CAS, got {path_str}"
    );
    assert!(idx.file_path.exists(), "blob path must exist on disk");
}

#[tokio::test]
async fn mixed_package_preserves_captured_bytes_and_serializes_missing_files() {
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
    let mut package = create_test_extracted_package(&dir);
    let mut captured = serde_json::to_vec(&package.resources[0].content).unwrap();
    captured.extend_from_slice(b"  \n");
    package
        .raw_bytes
        .insert(package.resources[0].file_path.clone(), captured.clone());
    package.resources[1].file_path = dir.path().join("never-extracted.json");
    storage.add_package(package).await.unwrap();

    let indexed = storage
        .find_resource("http://example.com/StructureDefinition/test-patient")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(std::fs::read(indexed.file_path).unwrap(), captured);
    let fallback = storage
        .find_resource("http://example.com/ValueSet/test-codes")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        storage.get_resource(&fallback).await.unwrap().content["id"],
        "test-codes"
    );
}

/// Re-installing the same package twice is idempotent: identical bytes
/// dedupe to the same blob, package_files row count stays stable.
#[tokio::test]
async fn add_package_dedups_identical_resource_bytes() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 4,
        fhir_cache_compat: false,
    };
    let storage = SqliteStorage::new(config).await.unwrap();
    let pkg = create_test_extracted_package(&temp_dir);
    storage.add_package(pkg.clone()).await.unwrap();

    // Same package re-added: short-circuits on `name+version` exists check.
    storage.add_package(pkg).await.unwrap();
    let pkgs = storage.list_packages().await.unwrap();
    assert_eq!(pkgs.len(), 1);

    // No orphans expected — every blob has at least one package_files row.
    let orphans = storage.list_orphan_blobs().await.unwrap();
    assert!(
        orphans.is_empty(),
        "no orphan blobs after idempotent re-install, got {orphans:?}"
    );
}

/// `record_tarball` round-trips through `get_tarball` and supports
/// upsert-on-conflict (re-recording the same `(name, version)` pair).
#[tokio::test]
async fn record_tarball_round_trip() {
    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 4,
        fhir_cache_compat: false,
    };
    let storage = SqliteStorage::new(config).await.unwrap();

    storage
        .record_tarball(
            "x.pkg",
            "1.0.0",
            "deadbeef",
            123,
            Some("sha512-AAA"),
            Some("sha1-bbb"),
            Some("https://packages.fhir.org"),
        )
        .await
        .unwrap();
    let rec = storage
        .get_tarball("x.pkg", "1.0.0")
        .await
        .unwrap()
        .expect("recorded tarball");
    assert_eq!(rec.blake3_hex, "deadbeef");
    assert_eq!(rec.size, 123);
    assert_eq!(rec.sri_sha512.as_deref(), Some("sha512-AAA"));

    // Re-record updates in place rather than failing on UNIQUE.
    storage
        .record_tarball(
            "x.pkg",
            "1.0.0",
            "cafebabe",
            456,
            Some("sha512-BBB"),
            None,
            None,
        )
        .await
        .unwrap();
    let rec2 = storage
        .get_tarball("x.pkg", "1.0.0")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rec2.blake3_hex, "cafebabe");
    assert_eq!(rec2.size, 456);
    assert_eq!(rec2.sri_sha1, None);
}

/// `verify_blobs` flags a tampered file. Hash mismatch surfaces with
/// the actual hash so operators can investigate.
#[tokio::test]
async fn verify_blobs_detects_tampering() {
    use octofhir_canonical_manager::store::FileCas;

    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 4,
        fhir_cache_compat: false,
    };
    let storage = SqliteStorage::new(config).await.unwrap();
    let pkg = create_test_extracted_package(&temp_dir);
    storage.add_package(pkg).await.unwrap();

    // Healthy state: no mismatches.
    let issues = storage.verify_blobs().await.unwrap();
    assert!(issues.is_empty(), "expected clean store, got {issues:?}");

    // Tamper: overwrite one blob with different bytes.
    let cas: &FileCas = storage.file_cas();
    let blob_root = cas.paths().blobs();
    let walk = walkdir::WalkDir::new(&blob_root);
    let mut blob_file = None;
    for entry in walk.into_iter().flatten() {
        if entry.file_type().is_file() {
            blob_file = Some(entry.path().to_path_buf());
            break;
        }
    }
    let blob_file = blob_file.expect("at least one blob exists after install");
    std::fs::write(&blob_file, b"tampered-bytes").unwrap();

    let issues = storage.verify_blobs().await.unwrap();
    assert_eq!(issues.len(), 1, "exactly one mismatch expected");
}

/// Searches that name a type read only that type, and a shared engine sees a package added
/// after its first search once it is invalidated.
#[tokio::test]
async fn typed_entries_and_shared_engine_invalidation() {
    use octofhir_canonical_manager::search::{SearchEngine, SearchQueryBuilder};
    use octofhir_canonical_manager::traits::SearchStorage;
    use std::sync::Arc;

    let temp_dir = setup_test_env();
    let config = StorageConfig {
        cache_dir: temp_dir.path().join("cache"),
        packages_dir: temp_dir.path().join("packages"),
        max_cache_size: "100MB".to_string(),
        connection_pool_size: 8,
        fhir_cache_compat: false,
    };
    let storage = Arc::new(SqliteStorage::new(config).await.unwrap());

    let engine = Arc::new(SearchEngine::new(storage.clone()));
    let value_sets = || async {
        SearchQueryBuilder::with_engine(engine.clone())
            .resource_type("ValueSet")
            .execute()
            .await
            .unwrap()
            .resources
            .len()
    };
    assert_eq!(value_sets().await, 0);

    storage
        .add_package(create_test_extracted_package(&temp_dir))
        .await
        .unwrap();
    let typed =
        SearchStorage::get_cache_entries_of_types(storage.as_ref(), &["ValueSet".into()]).await;
    assert_eq!(typed.len(), 1);
    assert_eq!(typed[0].resource_type, "ValueSet");

    // The engine's cached answer stands until it is told the storage changed.
    assert_eq!(value_sets().await, 0);
    engine.invalidate();
    assert_eq!(value_sets().await, 1);
}
