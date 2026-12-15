//! Coverage for `--frozen-lockfile` install semantics: drift detection,
//! match round-trip, and missing-lockfile rejection.

use octofhir_canonical_manager::{
    CanonicalManager, FcmConfig, InstallOptions, OptimizationConfig, PackageSpec, RegistryConfig,
    StorageConfig,
    error::{FcmError, StorageError},
};

use crate::common::{create_test_registry_with_packages, setup_test_env};

const PACKAGE: &str = "test.package";
const VERSION: &str = "1.0.0";

fn config_with_registry(temp: &std::path::Path, registry_url: String) -> FcmConfig {
    FcmConfig {
        registry: RegistryConfig {
            url: registry_url,
            timeout: 30,
            retry_attempts: 1,
            ..RegistryConfig::default()
        },
        packages: vec![],
        local_packages: vec![],
        resource_directories: vec![],
        storage: StorageConfig {
            cache_dir: temp.join("cache"),
            packages_dir: temp.join("packages"),
            max_cache_size: "100MB".to_string(),
            connection_pool_size: 8,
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
            durable_writes: true,
        },
    }
}

fn one_spec() -> Vec<PackageSpec> {
    vec![PackageSpec {
        name: PACKAGE.to_string(),
        version: VERSION.to_string(),
        priority: 1,
        url: None,
    }]
}

#[tokio::test]
async fn frozen_install_succeeds_when_lockfile_matches() {
    if crate::common::test_helpers::should_skip_net() {
        eprintln!("skipping net-bound test");
        return;
    }
    let temp = setup_test_env();
    let registry = create_test_registry_with_packages().await;
    let manager = CanonicalManager::new(config_with_registry(temp.path(), registry.url()))
        .await
        .expect("manager");

    manager
        .install_package(PACKAGE, VERSION)
        .await
        .expect("initial install");

    manager
        .write_lockfile(temp.path())
        .await
        .expect("write lockfile");

    let opts = InstallOptions {
        frozen_lockfile: true,
        project_root: Some(temp.path().to_path_buf()),
    };
    manager
        .install_packages_batch_with_options(one_spec(), opts)
        .await
        .expect("frozen install over matching lockfile must succeed");
}

#[tokio::test]
async fn frozen_install_fails_on_integrity_drift() {
    if crate::common::test_helpers::should_skip_net() {
        eprintln!("skipping net-bound test");
        return;
    }
    let temp = setup_test_env();
    let registry = create_test_registry_with_packages().await;
    let manager = CanonicalManager::new(config_with_registry(temp.path(), registry.url()))
        .await
        .expect("manager");

    manager
        .install_package(PACKAGE, VERSION)
        .await
        .expect("install");
    manager
        .write_lockfile(temp.path())
        .await
        .expect("write lockfile");

    let lock_path = temp.path().join("fcm.lock");
    let body = tokio::fs::read_to_string(&lock_path)
        .await
        .expect("read lockfile");
    // Replace whatever sha512 we just locked with a deterministic
    // wrong value of the right shape; build_lockfile will produce a
    // different hash on the next call and assert_lockfile_unchanged
    // must surface the diff.
    let tampered_line = "integrity = \"sha512-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\"";
    let tampered = body
        .lines()
        .map(|l| {
            if l.trim_start().starts_with("integrity = ") {
                tampered_line.to_string()
            } else {
                l.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    tokio::fs::write(&lock_path, tampered)
        .await
        .expect("rewrite lockfile");

    let opts = InstallOptions {
        frozen_lockfile: true,
        project_root: Some(temp.path().to_path_buf()),
    };
    let err = manager
        .install_packages_batch_with_options(one_spec(), opts)
        .await
        .expect_err("frozen install must fail on integrity drift");

    match err {
        FcmError::Storage(StorageError::LockfileDrift { details }) => {
            assert!(
                details.contains("integrity"),
                "drift message must mention integrity, got: {details}"
            );
            assert!(
                details.contains(PACKAGE),
                "drift message must name package, got: {details}"
            );
        }
        other => panic!("expected LockfileDrift, got {other:?}"),
    }

    // Lockfile on disk must remain untouched (still the tampered bytes).
    let after = tokio::fs::read_to_string(&lock_path)
        .await
        .expect("read lockfile after");
    assert!(
        after.contains("AAAAAAAAAAA"),
        "frozen install must not rewrite fcm.lock"
    );
}

#[tokio::test]
async fn frozen_install_fails_when_lockfile_missing() {
    if crate::common::test_helpers::should_skip_net() {
        eprintln!("skipping net-bound test");
        return;
    }
    let temp = setup_test_env();
    let registry = create_test_registry_with_packages().await;
    let manager = CanonicalManager::new(config_with_registry(temp.path(), registry.url()))
        .await
        .expect("manager");

    let opts = InstallOptions {
        frozen_lockfile: true,
        project_root: Some(temp.path().to_path_buf()),
    };
    let err = manager
        .install_packages_batch_with_options(one_spec(), opts)
        .await
        .expect_err("frozen install must fail without lockfile");

    match err {
        FcmError::Storage(StorageError::LockfileDrift { details }) => {
            assert!(
                details.contains("fcm.lock"),
                "missing-lockfile error must mention fcm.lock, got: {details}"
            );
        }
        other => panic!("expected LockfileDrift, got {other:?}"),
    }

    // The package must NOT have been installed: missing-lockfile is a
    // pre-flight check.
    assert!(
        manager
            .list_packages()
            .await
            .expect("list_packages")
            .is_empty(),
        "frozen install must abort before downloading anything"
    );
}

use crate::common::{MockPackageData, MockRegistry, should_skip_net};
use octofhir_canonical_manager::store::{LockedPackage, Lockfile};

const CHILD: &str = "test.child";

fn frozen(root: &std::path::Path) -> InstallOptions {
    InstallOptions {
        frozen_lockfile: true,
        project_root: Some(root.to_path_buf()),
    }
}

async fn graph_registry(with_child: bool) -> MockRegistry {
    let mut registry = MockRegistry::new().await;
    registry.add_package(
        MockPackageData::new(PACKAGE, VERSION)
            .with_dependencies([(CHILD.to_string(), VERSION.to_string())].into()),
    );
    if with_child {
        registry.add_package(MockPackageData::new(CHILD, VERSION));
    }
    registry.setup_mocks().await;
    registry
}

#[tokio::test]
async fn frozen_replay_fetches_only_locked_tarballs() {
    if should_skip_net() {
        return;
    }
    let registry = graph_registry(true).await;
    let source = setup_test_env();
    let manager = CanonicalManager::new(config_with_registry(source.path(), registry.url()))
        .await
        .unwrap();
    manager.install_packages_batch(one_spec()).await.unwrap();
    manager.write_lockfile(source.path()).await.unwrap();
    let bytes = std::fs::read(source.path().join("fcm.lock")).unwrap();
    let count = registry.received_requests().await.len();
    let empty = setup_test_env();
    let fresh = CanonicalManager::new(config_with_registry(empty.path(), registry.url()))
        .await
        .unwrap();
    fresh
        .install_packages_batch_with_options(one_spec(), frozen(source.path()))
        .await
        .unwrap();
    fresh
        .assert_package_complete(PACKAGE, VERSION)
        .await
        .unwrap();
    fresh.assert_store_complete().await.unwrap();
    fresh
        .assert_lockfile_unchanged(source.path())
        .await
        .unwrap();
    assert_eq!(
        bytes,
        std::fs::read(source.path().join("fcm.lock")).unwrap()
    );
    let requests = registry.received_requests().await;
    let mut paths: Vec<_> = requests[count..].iter().map(|r| r.url.path()).collect();
    paths.sort_unstable();
    assert_eq!(
        paths,
        ["/-/test.child-1.0.0.tgz", "/-/test.package-1.0.0.tgz"]
    );
}

#[tokio::test]
async fn non_frozen_retry_repairs_a_missing_dependency() {
    if should_skip_net() {
        return;
    }
    let mut registry = graph_registry(false).await;
    let temp = setup_test_env();
    let manager = CanonicalManager::new(config_with_registry(temp.path(), registry.url()))
        .await
        .unwrap();
    assert!(manager.install_packages_batch(one_spec()).await.is_err());
    assert!(
        manager
            .assert_package_complete(PACKAGE, VERSION)
            .await
            .is_err()
    );
    assert!(manager.assert_store_complete().await.is_err());
    assert!(manager.write_lockfile(temp.path()).await.is_err());
    assert!(!temp.path().join("fcm.lock").exists());
    registry.add_package(MockPackageData::new(CHILD, VERSION));
    registry.setup_mocks().await;
    manager.install_packages_batch(one_spec()).await.unwrap();
    manager
        .assert_package_complete(PACKAGE, VERSION)
        .await
        .unwrap();
    manager.assert_store_complete().await.unwrap();
    assert_eq!(manager.list_packages().await.unwrap().len(), 2);
}

fn pin(name: &str, url: String, data: &[u8]) -> LockedPackage {
    LockedPackage {
        name: name.to_owned(),
        version: VERSION.into(),
        resolved: url,
        integrity: Lockfile::compute_integrity(data),
        dependencies: vec![],
        fhir_version: Some("4.0.1".into()),
    }
}

#[tokio::test]
async fn frozen_rejects_invalid_graph_before_any_network_or_store_changes() {
    if should_skip_net() {
        return;
    }
    let temp = setup_test_env();
    let registry = graph_registry(true).await;
    let manager = CanonicalManager::new(config_with_registry(temp.path(), registry.url()))
        .await
        .unwrap();
    let mut original = Lockfile::empty();
    let mut root = pin(PACKAGE, format!("{}root", registry.url()), b"root");
    root.dependencies.push(format!("{CHILD}@{VERSION}"));
    original.packages.push(root.clone());
    original
        .packages
        .push(pin(CHILD, format!("{}child", registry.url()), b"child"));
    for case in [
        "duplicate",
        "dangling",
        "missing root",
        "integrity",
        "other origin",
        "signed URL",
        "credentials",
        "unrelated",
    ] {
        let mut lock = original.clone();
        match case {
            "duplicate" => lock.packages.push(root.clone()),
            "dangling" => {
                lock.packages.pop();
            }
            "missing root" => {
                lock.packages.remove(0);
            }
            "integrity" => lock.packages[1].integrity.clear(),
            "other origin" => lock.packages[1].resolved = "http://127.0.0.1:1/elsewhere".into(),
            "signed URL" => lock.packages[1].resolved.push_str("?token=secret"),
            "credentials" => {
                lock.packages[1].resolved = lock.packages[1]
                    .resolved
                    .replace("http://", "http://user:secret@")
            }
            "unrelated" => lock.packages[0].dependencies.clear(),
            _ => unreachable!(),
        }
        if matches!(case, "signed URL" | "credentials") {
            assert!(lock.save(temp.path()).await.is_err());
            std::fs::write(
                temp.path().join("fcm.lock"),
                toml::to_string(&lock).unwrap(),
            )
            .unwrap();
        } else {
            lock.save(temp.path()).await.unwrap();
        }
        let err = manager
            .install_packages_batch_with_options(one_spec(), frozen(temp.path()))
            .await
            .unwrap_err();
        assert!(
            matches!(err, FcmError::Storage(StorageError::LockfileDrift { .. })),
            "{case}: {err}"
        );
        assert!(!err.to_string().contains("secret"));
        assert!(registry.received_requests().await.is_empty(), "{case}");
        assert!(manager.list_packages().await.unwrap().is_empty());
    }
}

fn tarball(name: &str, version: &str, dependencies: serde_json::Value) -> Vec<u8> {
    use flate2::{Compression, write::GzEncoder};
    let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
    let manifest = serde_json::json!({"name":name,"version":version,"dependencies":dependencies,"fhirVersions":["4.0.1"]});
    let bytes = serde_json::to_vec(&manifest).unwrap();
    let mut header = tar::Header::new_gnu();
    header.set_size(bytes.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    tar.append_data(&mut header, "package/package.json", &bytes[..])
        .unwrap();
    tar.into_inner().unwrap().finish().unwrap()
}

#[tokio::test]
async fn frozen_verifies_all_archives_before_committing_any_package() {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
    if should_skip_net() {
        return;
    }
    for case in ["digest", "identity", "version", "edge", "redirect"] {
        let registry = MockServer::start().await;
        let temp = setup_test_env();
        let manager = CanonicalManager::new(config_with_registry(temp.path(), registry.uri()))
            .await
            .unwrap();
        let child = tarball(CHILD, VERSION, serde_json::json!({}));
        let root = tarball(
            if case == "identity" { "other" } else { PACKAGE },
            if case == "version" { "2.0.0" } else { VERSION },
            serde_json::json!({"test.child":if case=="edge" {"2.0.0"} else {VERSION}}),
        );
        let mut lock = Lockfile::empty();
        lock.packages
            .push(pin(CHILD, format!("{}/child", registry.uri()), &child));
        let mut parent = pin(PACKAGE, format!("{}/root", registry.uri()), &root);
        parent.dependencies.push(format!("{CHILD}@{VERSION}"));
        lock.packages.push(parent);
        lock.save(temp.path()).await.unwrap();
        Mock::given(path("/child"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(child))
            .mount(&registry)
            .await;
        let response = match case {
            "digest" => ResponseTemplate::new(200).set_body_bytes(b"changed".to_vec()),
            "redirect" => ResponseTemplate::new(302)
                .insert_header("location", format!("{}/unlocked", registry.uri())),
            _ => ResponseTemplate::new(200).set_body_bytes(root),
        };
        Mock::given(path("/root"))
            .respond_with(response)
            .mount(&registry)
            .await;
        let err = manager
            .install_packages_batch_with_options(one_spec(), frozen(temp.path()))
            .await
            .unwrap_err();
        assert!(
            matches!(err, FcmError::Storage(StorageError::LockfileDrift { .. })),
            "{case}: {err}"
        );
        let requests = registry.received_requests().await.unwrap();
        assert_eq!(
            requests.iter().map(|r| r.url.path()).collect::<Vec<_>>(),
            ["/child", "/root"],
            "{case}"
        );
        assert!(manager.list_packages().await.unwrap().is_empty(), "{case}");
    }
}

/// These US Core versions have dependencies in package/package.json but
/// packages.fhir.org omits them from the npm metadata. No live registry here.
#[tokio::test]
async fn first_install_walks_archive_dependencies_and_replays_without_metadata() {
    use octofhir_canonical_manager::CollectingCallback;
    use serde_json::json;
    use std::sync::Arc;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

    const US: &str = "hl7.fhir.us.core";
    const CDC: &str = "us.cdc.phinvads";
    const R4: &str = "hl7.fhir.r4.core";
    for mode in [
        "batch",
        "simple",
        "parallel",
        "callback",
        #[cfg(feature = "cli")]
        "progress",
    ] {
        let version = if mode == "batch" || mode == "parallel" {
            "9.0.0"
        } else {
            "6.1.0"
        };
        let registry = MockServer::start().await;
        let url = registry.uri();
        for (name, v, deps) in [
            (US, version, json!({(CDC):"0.12.0"})),
            (CDC, "0.12.0", json!({(R4):"4.0.1"})),
            (R4, "4.0.1", json!({})),
        ] {
            let artifact = format!("/{name}/{v}");
            Mock::given(path(format!("/{name}")))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "name":name, "versions":{(v):{"name":name,"version":v,
                      "fhirVersions":["R4"],"dist":{"tarball":format!("{url}{artifact}")}
                    }}
                })))
                .mount(&registry)
                .await;
            Mock::given(path(artifact))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(tarball(name, v, deps)))
                .mount(&registry)
                .await;
        }
        let make_manager = |root: &std::path::Path| {
            let mut config = config_with_registry(root, url.clone());
            config.registry.fallbacks.clear();
            CanonicalManager::new(config)
        };
        let source = setup_test_env();
        let manager = make_manager(source.path()).await.unwrap();
        let package = PackageSpec {
            name: US.into(),
            version: version.into(),
            priority: 1,
            url: None,
        };
        match mode {
            "batch" => manager
                .install_packages_batch(vec![package.clone()])
                .await
                .unwrap(),
            "simple" => manager.install_package(US, version).await.unwrap(),
            "parallel" => manager
                .install_packages_parallel(vec![package.clone()])
                .await
                .unwrap(),
            "callback" => manager
                .install_package_with_callback(US, version, Arc::new(CollectingCallback::new()))
                .await
                .unwrap(),
            #[cfg(feature = "cli")]
            "progress" => manager
                .install_package_with_progress(
                    US,
                    version,
                    &mut octofhir_canonical_manager::cli::ProgressContext::new(),
                )
                .await
                .unwrap(),
            _ => unreachable!(),
        }
        assert_eq!(
            manager.list_packages().await.unwrap().len(),
            3,
            "{mode} {version}"
        );
        manager.assert_package_complete(US, version).await.unwrap();
        assert!(
            manager
                .package_dir(US, version)
                .await
                .unwrap()
                .join("package/package.json")
                .is_file()
        );
        manager.write_lockfile(source.path()).await.unwrap();
        let lock = Lockfile::load_or_empty(source.path()).await.unwrap();
        let parent = lock.packages.iter().find(|p| p.name == US).unwrap();
        assert!(
            lock.packages
                .iter()
                .all(|p| p.fhir_version.as_deref() == Some("4.0.1"))
        );
        assert_eq!(parent.dependencies, [format!("{CDC}@0.12.0")]);
        assert_eq!(parent.resolved, format!("{url}/{US}/{version}"));
        let count = registry.received_requests().await.unwrap().len();
        let destination = setup_test_env();
        let fresh = make_manager(destination.path()).await.unwrap();
        fresh
            .install_packages_batch_with_options(vec![package], frozen(source.path()))
            .await
            .unwrap();
        fresh.assert_store_complete().await.unwrap();
        let requests = registry.received_requests().await.unwrap();
        let mut paths: Vec<_> = requests[count..]
            .iter()
            .map(|r| r.url.path().to_string())
            .collect();
        paths.sort();
        assert_eq!(
            paths,
            [
                format!("/{R4}/4.0.1"),
                format!("/{US}/{version}"),
                format!("/{CDC}/0.12.0")
            ]
        );
    }
}

#[tokio::test]
async fn first_install_rejects_unsafe_or_conflicting_archive_edges() {
    use serde_json::json;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
    if should_skip_net() {
        return;
    }
    for deps in [json!({(CHILD):"2.0.0"}), json!({"../outside":"1.0.0"})] {
        let registry = MockServer::start().await;
        let temp = setup_test_env();
        let mut cfg = config_with_registry(temp.path(), registry.uri());
        cfg.registry.fallbacks.clear();
        let manager = CanonicalManager::new(cfg).await.unwrap();
        Mock::given(path(format!("/{PACKAGE}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
              "name":PACKAGE, "versions":{(VERSION):{
                "name":PACKAGE, "version":VERSION, "dependencies":{(CHILD): VERSION},
                "dist":{"tarball":format!("{}/archive",registry.uri())}
              }}
            })))
            .mount(&registry)
            .await;
        Mock::given(path("/archive"))
            .respond_with(
                ResponseTemplate::new(200).set_body_bytes(tarball(PACKAGE, VERSION, deps)),
            )
            .mount(&registry)
            .await;
        let err = manager
            .install_packages_batch(one_spec())
            .await
            .unwrap_err();
        assert!(
            matches!(err, FcmError::Storage(StorageError::LockfileDrift { .. })),
            "{err}"
        );
        assert!(manager.list_packages().await.unwrap().is_empty());
        assert!(
            registry
                .received_requests()
                .await
                .unwrap()
                .iter()
                .all(|req| matches!(req.url.path(), "/test.package" | "/archive"))
        );
    }
}
