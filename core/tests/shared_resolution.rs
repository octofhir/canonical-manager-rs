#![cfg(feature = "sqlite")]

use octofhir_canonical_core::{CanonicalManager, FcmConfig, SqliteStorage};
use serde_json::json;
use std::{fs, sync::Arc};

const A: &str = "https://example.org/ValueSet/a";
const B: &str = "https://example.org/ValueSet/b";
const C: &str = "https://example.org/ValueSet/c";

async fn fixture() -> (tempfile::TempDir, CanonicalManager) {
    let root = tempfile::tempdir().unwrap();
    let mut config = FcmConfig::test_config(root.path());
    config.optimization.enable_metrics = true;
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

#[tokio::test]
async fn batch_reuses_only_successful_identical_requests_within_one_call() {
    let (root, manager) = fixture().await;
    install(&root, &manager, "1.0.0").await;
    install(&root, &manager, "2.0.0").await;
    let missing = format!("{A}|9.0.0");
    let pinned = format!("{A}|1.0.0");
    let urls = [
        A.to_owned(),
        missing.clone(),
        B.to_owned(),
        pinned.clone(),
        A.to_owned(),
        missing.clone(),
        pinned,
    ];
    let before = manager
        .get_performance_metrics()
        .await
        .unwrap()
        .search_operations
        .searches_performed;
    let mut results = manager.batch_resolve(&urls).await.unwrap();
    let reads = manager
        .get_performance_metrics()
        .await
        .unwrap()
        .search_operations
        .searches_performed
        - before;
    assert_eq!(reads, 5, "three distinct successes and two failed attempts");
    assert_eq!(
        results
            .iter()
            .map(|r| (
                r.resource.id.as_str(),
                r.resource.version.as_deref().unwrap()
            ))
            .collect::<Vec<_>>(),
        [
            ("a", "2.0.0"),
            ("b", "2.0.0"),
            ("a", "1.0.0"),
            ("a", "2.0.0"),
            ("a", "1.0.0")
        ]
    );
    results[0].resource.content["id"] = json!("changed");
    assert_eq!(results[3].resource.content["id"], "a");
    assert!(manager.batch_resolve(&[missing]).await.unwrap().is_empty());
    install(&root, &manager, "3.0.0").await;
    assert_eq!(
        manager.batch_resolve(&urls).await.unwrap()[0]
            .resource
            .content["version"],
        "3.0.0"
    );
}

#[tokio::test]
async fn independent_stores_isolate_package_releases_even_with_identical_business_pins() {
    let (old_root, old) = fixture().await;
    let (new_root, new) = fixture().await;
    let pin = format!("{A}|1.0.0");
    for (root, manager, release) in [(&old_root, &old, "6.1.0"), (&new_root, &new, "9.0.0")] {
        let dir = root.path().join("input");
        fs::create_dir(&dir).unwrap();
        fs::write(
            dir.join("package.json"),
            json!({"name":"test.terms","version":release,"fhirVersions":["4.0.1"]}).to_string(),
        )
        .unwrap();
        fs::write(
            dir.join("a.json"),
            json!({"resourceType":"ValueSet","id":"a","url":A,"version":"1.0.0","description":release}).to_string(),
        ).unwrap();
        manager.load_from_directory(&dir, None).await.unwrap();
    }

    let old_cache = old.resolution_cache(2);
    let new_cache = new.resolution_cache(2);
    for key in [A, &pin, A, &pin] {
        let (left, right) = tokio::join!(old.resolve(key), new.resolve(key));
        let (cached_left, cached_right) =
            tokio::join!(old_cache.resolve(key), new_cache.resolve(key));
        for (answer, cached, release) in [
            (left.unwrap(), cached_left.unwrap(), "6.1.0"),
            (right.unwrap(), cached_right.unwrap(), "9.0.0"),
        ] {
            assert_eq!(answer.package_info.version, release);
            assert_eq!(answer.resource.content["description"], release);
            assert_eq!(answer.resource.content, cached.resource.content);
        }
    }
}
