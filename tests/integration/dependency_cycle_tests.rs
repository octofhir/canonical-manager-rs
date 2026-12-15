//! Dependency cycles must visit each package once, including local overrides.
use std::{fs, sync::Arc, time::Duration};

use octofhir_canonical_manager::{
    CanonicalManager, CollectingCallback, InstallEvent, PackageSpec, config::LocalPackageSpec,
};
use tokio::time::timeout;

use crate::common::{
    MockPackageData, MockRegistry, create_test_config, create_test_package_structure,
    setup_test_env, should_skip_net,
};

const VERSION: &str = "1.0.0";
const A: &str = "cycle.a";
const B: &str = "cycle.b";

fn spec(name: &str) -> PackageSpec {
    PackageSpec {
        name: name.into(),
        version: VERSION.into(),
        priority: 1,
        url: None,
    }
}

async fn manager(local: &[&str]) -> (tempfile::TempDir, MockRegistry, CanonicalManager) {
    let temp = setup_test_env();
    let mut registry = MockRegistry::new().await;
    let mut config = create_test_config(temp.path());
    config.registry.url = registry.url();
    config.registry.fallbacks.clear();
    config.registry.retry_attempts = 1;
    config.optimization.parallel_workers = 1;
    config.optimization.enable_metrics = false;
    for (name, dep) in [(A, B), (B, A)] {
        if local.contains(&name) {
            create_test_package_structure(temp.path(), name, VERSION).unwrap();
            let path = temp.path().join(format!("{name}-{VERSION}"));
            let manifest = path.join("package.json");
            let mut json: serde_json::Value =
                serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
            json["dependencies"][dep] = VERSION.into();
            fs::write(manifest, serde_json::to_vec(&json).unwrap()).unwrap();
            config.local_packages.push(LocalPackageSpec {
                name: name.into(),
                version: VERSION.into(),
                priority: 1,
                path,
            });
        } else {
            registry.add_package(
                MockPackageData::new(name, VERSION)
                    .with_dependencies([(dep.into(), VERSION.into())].into()),
            );
        }
    }
    registry.setup_mocks().await;
    let manager = CanonicalManager::new(config).await.unwrap();
    (temp, registry, manager)
}

async fn assert_installed(manager: &CanonicalManager, registry: &MockRegistry, local: &[&str]) {
    let mut packages = manager.list_packages().await.unwrap();
    packages.sort();
    assert_eq!(
        packages,
        [format!("{A}@{VERSION}"), format!("{B}@{VERSION}")]
    );
    let requests = registry.received_requests().await;
    for name in [A, B] {
        if local.contains(&name) {
            assert!(!requests.iter().any(|r| r.url.path().contains(name)));
        } else {
            let path = format!("/-/{name}-{VERSION}.tgz");
            assert_eq!(
                requests.iter().filter(|r| r.url.path() == path).count(),
                1,
                "{name}"
            );
        }
    }
}

#[tokio::test]
async fn cyclic_batch_handles_local_registry_and_mixed_edges() {
    if should_skip_net() {
        return;
    }
    for local in [&[A, B][..], &[A], &[B], &[]] {
        let (_temp, registry, manager) = manager(local).await;
        timeout(
            Duration::from_secs(10),
            manager.install_packages_batch(vec![spec(A), spec(B)]),
        )
        .await
        .expect("batch dependency walk stalled")
        .unwrap();
        assert_installed(&manager, &registry, local).await;
    }
}

#[tokio::test]
async fn single_worker_does_not_reacquire_a_parent_lock() {
    if should_skip_net() {
        return;
    }
    for local in [&[A, B][..], &[B], &[]] {
        let (_temp, registry, manager) = manager(local).await;
        timeout(Duration::from_secs(10), manager.install_package(A, VERSION))
            .await
            .expect("single worker stalled")
            .unwrap();
        assert_installed(&manager, &registry, local).await;
    }
}

#[tokio::test]
async fn callback_uses_local_override_and_records_registry_provenance() {
    if should_skip_net() {
        return;
    }
    let (_temp, registry, manager) = manager(&[A]).await;
    let callback = Arc::new(CollectingCallback::new());
    timeout(
        Duration::from_secs(10),
        manager.install_package_with_callback(A, VERSION, callback.clone()),
    )
    .await
    .expect("callback dependency walk stalled")
    .unwrap();
    assert_installed(&manager, &registry, &[A]).await;
    assert_eq!(
        callback
            .events()
            .iter()
            .filter(|event| matches!(event, InstallEvent::PackageInstalled { .. }))
            .count(),
        2
    );
    assert!(matches!(
        callback.events().last(),
        Some(InstallEvent::Completed {
            total_installed: 2,
            ..
        })
    ));
    let lock = manager.build_lockfile().await.unwrap();
    let entry = lock.packages.iter().find(|p| p.name == B).unwrap();
    assert!(entry.integrity.starts_with("sha512-"));
    assert_eq!(entry.dependencies, [format!("{A}@{VERSION}")]);
}

#[cfg(feature = "cli")]
#[tokio::test]
async fn cli_counts_and_installs_each_local_package_once() {
    use octofhir_canonical_manager::cli::ProgressContext;
    if should_skip_net() {
        return;
    }
    let (_temp, registry, manager) = manager(&[A, B]).await;
    assert_eq!(
        manager.count_packages_to_install(A, VERSION).await.unwrap(),
        2
    );
    let mut progress = ProgressContext::new();
    progress.set_total(2, "Installing");
    timeout(
        Duration::from_secs(10),
        manager.install_package_with_progress(A, VERSION, &mut progress),
    )
    .await
    .expect("CLI dependency walk stalled")
    .unwrap();
    assert_eq!(progress.current, 2);
    assert_installed(&manager, &registry, &[A, B]).await;
}

#[tokio::test]
async fn registry_releases_parent_while_dependency_is_locked() {
    use octofhir_canonical_manager::store::{PackageInstallLock, StorePaths};
    if should_skip_net() {
        return;
    }
    let (temp, registry, manager) = manager(&[]).await;
    let paths = StorePaths::with_root(temp.path().join("cache/store"));
    let held = PackageInstallLock::acquire(&paths, B, VERSION)
        .await
        .unwrap();
    let manager = Arc::new(manager);
    let worker = Arc::clone(&manager);
    let installing =
        tokio::spawn(async move { worker.install_packages_batch(vec![spec(A)]).await });
    // Let the first install reach the second package. It must not monopolise
    // the first package's lock for the duration of our simulated slow install.
    timeout(Duration::from_secs(10), async {
        while manager.list_packages().await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _parent = PackageInstallLock::acquire(&paths, A, VERSION)
            .await
            .unwrap();
        assert!(!installing.is_finished());
    })
    .await
    .expect("A remained locked while waiting for B");
    drop(held);
    timeout(Duration::from_secs(10), installing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_installed(&manager, &registry, &[]).await;
}
