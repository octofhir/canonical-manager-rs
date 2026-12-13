//! End-to-end install → resolve → search test against the wiremock-based
//! `MockRegistry`. Hits no real network: the registry serves a canned
//! StructureDefinition tarball, the manager installs it, and we verify
//! that resolution by canonical URL plus full-text search both observe
//! the resource without any extra setup.

use octofhir_canonical_manager::{
    CanonicalManager, FcmConfig, OptimizationConfig, RegistryConfig, StorageConfig,
};

use crate::common::{create_test_registry_with_packages, setup_test_env};

#[tokio::test]
async fn a_missing_transitive_pin_stops_the_plan_before_any_download() {
    use octofhir_canonical_manager::PackageSpec;
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    for (name, version, dependencies) in [
        ("test.ig", "1.0.0", json!({"test.profiles": "2.0.0"})),
        ("test.profiles", "2.0.0", json!({"test.core": "4.0.1"})),
        ("test.core", "4.0.2", json!({})),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/{name}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "name": name, "version": version, "dependencies": dependencies,
                "dist": {"tarball": format!("{}/package.tgz", server.uri())}
            })))
            .expect(1)
            .mount(&server)
            .await;
    }
    Mock::given(path("/package.tgz"))
        .respond_with(ResponseTemplate::new(404))
        .expect(0)
        .mount(&server)
        .await;

    let temp = setup_test_env();
    let mut config = crate::common::test_helpers::create_test_config(temp.path());
    config.registry.url = server.uri();
    config.registry.fallbacks.clear();
    let manager = CanonicalManager::new(config).await.unwrap();
    let error = manager
        .install_packages_parallel(vec![PackageSpec {
            name: "test.ig".into(),
            version: "1.0.0".into(),
            priority: 1,
            url: None,
        }])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("test.core@4.0.1"), "{error}");
    assert!(manager.list_packages().await.unwrap().is_empty());
}

#[tokio::test]
async fn install_then_resolve_then_search_roundtrips() {
    if crate::common::test_helpers::should_skip_net() {
        eprintln!("skipping net-bound test");
        return;
    }

    let temp_dir = setup_test_env();
    let registry = create_test_registry_with_packages().await;

    let config = FcmConfig {
        registry: RegistryConfig {
            url: registry.url(),
            timeout: 30,
            retry_attempts: 1,
            ..RegistryConfig::default()
        },
        packages: vec![],
        local_packages: vec![],
        resource_directories: vec![],
        storage: StorageConfig {
            cache_dir: temp_dir.path().join("cache"),
            packages_dir: temp_dir.path().join("packages"),
            max_cache_size: "50MB".to_string(),
            connection_pool_size: 4,
            fhir_cache_compat: false,
        },
        optimization: OptimizationConfig {
            parallel_workers: 1,
            batch_size: 100,
            enable_checksums: false,
            checksum_algorithm: "blake3".to_string(),
            checksum_cache_size: 1000,
            enable_metrics: false,
            metrics_interval: "30s".to_string(),
            durable_writes: false,
        },
    };

    let manager = CanonicalManager::new(config)
        .await
        .expect("manager creation");

    // Install — `test.package@1.0.0` is registered by
    // `create_test_registry_with_packages` and ships a single
    // StructureDefinition with canonical URL
    // `http://example.com/test.package/StructureDefinition/test`.
    manager
        .install_package("test.package", "1.0.0")
        .await
        .expect("install succeeds");

    let packages = manager.list_packages().await.expect("list packages");
    assert!(
        packages.iter().any(|p| p == "test.package@1.0.0"),
        "installed list should contain test.package@1.0.0; got {packages:?}"
    );

    // Resolve the canonical URL the mock tarball publishes.
    let canonical = "http://example.com/test.package/StructureDefinition/test";
    let resolved = manager
        .resolve(canonical)
        .await
        .expect("resolve installed canonical URL");
    assert_eq!(
        resolved.canonical_url, canonical,
        "resolved canonical URL should match request"
    );
    assert_eq!(
        resolved.resource.resource_type, "StructureDefinition",
        "resource type should round-trip from tarball"
    );
    assert_eq!(
        resolved.package_info.name, "test.package",
        "resolved package name should match installed package"
    );

    // Search — text index should pick up the resource type / canonical URL.
    let hits = manager
        .search()
        .await
        .resource_type("StructureDefinition")
        .execute()
        .await
        .expect("search executes");
    assert!(
        hits.resources
            .iter()
            .any(|r| r.index.canonical_url == canonical),
        "search should surface installed StructureDefinition; got {} hit(s)",
        hits.resources.len()
    );
}

// The interactive install path uses a different entry point from install --all.
// Use a child process with its own HOME to isolate the cross-tool package cache.
#[cfg(all(unix, feature = "cli"))]
#[tokio::test]
async fn cli_install_mirrors_the_package_and_dependencies_when_enabled() {
    let temp = tempfile::tempdir().unwrap();
    let registry = create_test_registry_with_packages().await;
    let mut config = FcmConfig::test_config(temp.path());
    config.registry.url = registry.url();
    config.registry.fallbacks.clear();
    config.registry.retry_attempts = 1;
    config.storage.fhir_cache_compat = true;
    std::fs::write(
        temp.path().join("fcm.toml"),
        toml::to_string(&config).unwrap(),
    )
    .unwrap();

    let home = temp.path().to_owned();
    let result = tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_octofhir-fcm"))
            .args(["install", "hl7.fhir.us.core@6.1.0"])
            .current_dir(&home)
            .env_clear()
            .env("HOME", &home)
            .env("TMPDIR", &home)
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(result.status.success(), "{result:?}");
    for package in ["hl7.fhir.us.core-6.1.0", "hl7.fhir.r4.core-4.0.1"] {
        let root = temp
            .path()
            .join(".fhir/packages")
            .join(package)
            .join("package");
        assert!(root.join("package.json").is_file(), "{package}");
        assert!(
            root.join("StructureDefinition-test.json").is_file(),
            "{package}"
        );
    }
}
