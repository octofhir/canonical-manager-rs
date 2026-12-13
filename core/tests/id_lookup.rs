#![cfg(feature = "sqlite")]

use octofhir_canonical_core::{
    CanonicalManager, FcmConfig, FcmError, ResourceScope, SqliteStorage, error::ResolutionError,
    resolver::ResolutionPath,
};
use serde_json::{Value, json};
use std::{fs, path::Path, sync::Arc};

async fn manager(root: &Path) -> CanonicalManager {
    let config = FcmConfig::test_config(root);
    let storage = Arc::new(SqliteStorage::new(config.storage.clone()).await.unwrap());
    CanonicalManager::new_with_storage(config, storage.clone(), storage)
        .await
        .unwrap()
}

fn write_package(
    root: &Path,
    version: &str,
    release: &str,
    resources: &[Value],
) -> std::path::PathBuf {
    let path = root.join(version);
    fs::create_dir(&path).unwrap();
    fs::write(
        path.join("package.json"),
        json!({
            "name": "test.profiles", "version": version, "fhirVersions": [release]
        })
        .to_string(),
    )
    .unwrap();
    for (index, resource) in resources.iter().enumerate() {
        fs::write(path.join(format!("{index}.json")), resource.to_string()).unwrap();
    }
    path
}

#[tokio::test]
async fn logical_ids_are_case_sensitive_and_use_package_versions_not_business_versions() {
    let root = tempfile::tempdir().unwrap();
    let manager = manager(root.path()).await;
    let canonical = "https://example.org/StructureDefinition/shared";
    for (version, release) in [("1.0.0", "4.0.1"), ("2.0.0", "5.0.0"), ("3.0.0", "5.0.0")] {
        let path = write_package(
            root.path(),
            version,
            release,
            &[
                json!({"resourceType":"StructureDefinition","id":"Profile.1","url":canonical,"version":"9.0.0","publisher":version}),
                json!({"resourceType":"StructureDefinition","id":"profile.1","url":"https://example.org/lower"}),
                json!({"resourceType":"ValueSet","id":"Profile.1","url":"https://example.org/codes"}),
            ],
        );
        manager.load_from_directory(&path, None).await.unwrap();
    }
    let package = ResourceScope::Package {
        name: "test.profiles",
        version: "2.0.0",
    };
    let resolved = manager
        .resolve_by_id("StructureDefinition", "Profile.1", package)
        .await
        .unwrap();
    assert!(matches!(
        resolved.resolution_path,
        ResolutionPath::ResourceId
    ));
    assert_eq!(resolved.package_info.version, "2.0.0");
    assert_eq!(resolved.metadata.version.as_deref(), Some("9.0.0"));
    assert_eq!(resolved.resource.content["publisher"], "2.0.0");
    assert_eq!(resolved.canonical_url, canonical);
    assert_eq!(
        manager
            .find_by_type_and_id("StructureDefinition", "PROFILE.1")
            .await
            .unwrap()
            .len(),
        6
    );

    let r4 = ResourceScope::FhirVersion("4.0.1");
    let r5 = ResourceScope::FhirVersion("5.0.0");
    let found = manager
        .resolve_by_id("StructureDefinition", "Profile.1", r4)
        .await
        .unwrap();
    assert_eq!(found.package_info.version, "1.0.0");
    assert!(matches!(
        manager
            .resolve_by_id("StructureDefinition", "Profile.1", r5)
            .await,
        Err(FcmError::Resolution(ResolutionError::AmbiguousResourceId {
            matches: 2,
            ..
        }))
    ));
    for (id, scope) in [
        ("PROFILE.1", package),
        (
            "Profile.1",
            ResourceScope::Package {
                name: "test.profiles",
                version: "9.0.0",
            },
        ),
        (
            "Profile.1",
            ResourceScope::Package {
                name: "other",
                version: "2.0.0",
            },
        ),
        ("Profile.1", ResourceScope::FhirVersion("4.3.0")),
    ] {
        assert!(matches!(
            manager
                .resolve_by_id("StructureDefinition", id, scope)
                .await,
            Err(FcmError::Resolution(
                ResolutionError::ResourceIdNotFound { .. }
            ))
        ));
    }
}

#[tokio::test]
async fn same_id_in_one_package_is_ambiguous_even_with_different_business_versions() {
    let root = tempfile::tempdir().unwrap();
    let manager = manager(root.path()).await;
    let path = write_package(
        root.path(),
        "1.0.0",
        "4.0.1",
        &[
            json!({"resourceType":"ValueSet","id":"colors","url":"https://example.org/colors","version":"1"}),
            json!({"resourceType":"ValueSet","id":"colors","url":"https://example.org/colors","version":"2"}),
            json!({"resourceType":"Patient","id":"demo-1","active":true}),
        ],
    );
    manager.load_from_directory(&path, None).await.unwrap();
    let package = ResourceScope::Package {
        name: "test.profiles",
        version: "1.0.0",
    };
    assert!(matches!(
        manager.resolve_by_id("ValueSet", "colors", package).await,
        Err(FcmError::Resolution(ResolutionError::AmbiguousResourceId {
            matches: 2,
            ..
        }))
    ));
    let result = manager
        .resolve_by_id("Patient", "demo-1", package)
        .await
        .unwrap();
    assert_eq!(result.resource.content["active"], true);
    assert_eq!(result.canonical_url, "Patient/demo-1");
}

#[tokio::test]
async fn stale_index_and_invalid_references_do_not_return_an_unrelated_resource() {
    let root = tempfile::tempdir().unwrap();
    let manager = manager(root.path()).await;
    let path = write_package(
        root.path(),
        "1.0.0",
        "4.0.1",
        &[json!({"resourceType":"ValueSet","id":"actual","url":"https://example.org/codes"})],
    );
    fs::write(
        path.join(".index.json"),
        json!({"files":[
            {"filename":"0.json","resourceType":"ValueSet","id":"stale"}
        ]})
        .to_string(),
    )
    .unwrap();
    manager.load_from_directory(&path, None).await.unwrap();
    let scope = ResourceScope::FhirVersion("4.0.1");
    assert!(matches!(
        manager.resolve_by_id("ValueSet", "stale", scope).await,
        Err(FcmError::Resolution(
            ResolutionError::ResourceIdentityMismatch { .. }
        ))
    ));
    for (kind, id, scope) in [
        ("ValueSet", "", scope),
        ("ValueSet", "a/b", scope),
        ("ValueSet", "bad_id", scope),
        ("ValueSet", &"a".repeat(65), scope),
        ("", "valid", scope),
        ("ValueSet", "valid", ResourceScope::FhirVersion("")),
        (
            "ValueSet",
            "valid",
            ResourceScope::Package {
                name: "test",
                version: "",
            },
        ),
    ] {
        assert!(matches!(
            manager.resolve_by_id(kind, id, scope).await,
            Err(FcmError::Resolution(
                ResolutionError::InvalidResourceLookup { .. }
            ))
        ));
    }
}
