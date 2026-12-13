#![cfg(feature = "sqlite")]

use octofhir_canonical_core::{CanonicalManager, FcmConfig, SqliteStorage};
use serde_json::json;
use std::{fs, sync::Arc};

const A: &str = "https://example.org/ValueSet/a";
const B: &str = "https://example.org/ValueSet/b";
const C: &str = "https://example.org/ValueSet/c";

async fn fixture() -> (tempfile::TempDir, CanonicalManager) {
    let root = tempfile::tempdir().unwrap();
    let config = FcmConfig::test_config(root.path());
    let storage = Arc::new(SqliteStorage::new(config.storage.clone()).await.unwrap());
    let manager = CanonicalManager::new_with_storage(config, storage.clone(), storage)
        .await
        .unwrap();
    (root, manager)
}

async fn install(root: &tempfile::TempDir, manager: &CanonicalManager, version: &str) {
    let dir = root.path().join(version);
    fs::create_dir(&dir).unwrap();
    fs::write(
        dir.join("package.json"),
        json!({"name":"test.terms","version":version,"fhirVersions":["4.0.1"]}).to_string(),
    )
    .unwrap();
    for url in [A, B, C] {
        let id = url.rsplit('/').next().unwrap();
        fs::write(
            dir.join(format!("{id}.json")),
            json!({"resourceType":"ValueSet","id":id,"url":url,"version":version}).to_string(),
        )
        .unwrap();
    }
    manager.load_from_directory(&dir, None).await.unwrap();
}

#[tokio::test]
async fn misses_retry_and_updates_retire_cached_versions() {
    let (root, manager) = fixture().await;
    let cache = manager.resolution_cache(3);
    assert!(cache.resolve(A).await.is_err());
    install(&root, &manager, "1.0.0").await;
    let prior = cache.resolve(A).await.unwrap();
    assert_eq!(prior.resource.content["version"], "1.0.0");
    install(&root, &manager, "2.0.0").await;
    let fresh = cache.resolve(A).await.unwrap();
    assert_eq!(fresh.resource.content["version"], "2.0.0");
    assert_eq!(prior.resource.content["version"], "1.0.0");
    let pinned = cache.resolve(&format!("{A}|1.0.0")).await.unwrap();
    assert_eq!(pinned.resource.content, prior.resource.content);
    assert!(cache.resolve(&format!("{A}|9.0.0")).await.is_err());
    assert!(Arc::ptr_eq(&fresh, &cache.resolve(A).await.unwrap()));
    manager.invalidate_indexes();
    assert!(!Arc::ptr_eq(&fresh, &cache.resolve(A).await.unwrap()));
}

#[tokio::test]
async fn concurrent_lookups_share_bodies_and_respect_lru_capacity() {
    let (root, manager) = fixture().await;
    install(&root, &manager, "1.0.0").await;
    let cache = manager.resolution_cache(2);
    let (first, second) = tokio::join!(cache.resolve(A), cache.resolve(A));
    let first = first.unwrap();
    assert!(Arc::ptr_eq(&first, &second.unwrap()));
    let b = cache.resolve(B).await.unwrap();
    assert!(Arc::ptr_eq(&first, &cache.resolve(A).await.unwrap()));
    cache.resolve(C).await.unwrap();
    assert!(Arc::ptr_eq(&first, &cache.resolve(A).await.unwrap()));
    assert!(!Arc::ptr_eq(&b, &cache.resolve(B).await.unwrap()));
    let uncached = manager.resolution_cache(0);
    assert!(!Arc::ptr_eq(
        &uncached.resolve(A).await.unwrap(),
        &uncached.resolve(A).await.unwrap()
    ));
}
