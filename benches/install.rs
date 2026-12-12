//! Install-pipeline benchmarks.
//!
//! End-to-end `install` is dominated by network + tar extraction, both
//! of which are network-bound and not the part we control. This bench
//! focuses on the parts we can iterate on cheaply: the
//! `add_packages_batch` indexing path that turns an [`ExtractedPackage`]
//! into the persisted SQLite + file-CAS state.
//!
//! Exercise the manager's path through UnifiedStorage with 3, 10 or 30
//! small packages on disk and one larger in-memory extract. Each iteration
//! starts with an empty database and file store.
//!
//! Run with `cargo bench --bench install`.

mod common;

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use octofhir_canonical_manager::config::StorageConfig;
use octofhir_canonical_manager::unified_storage::UnifiedStorage;
use std::hint::black_box;
use tempfile::TempDir;

fn bench_batch_index(c: &mut Criterion) {
    // Multi-thread runtime: deadpool-sqlite's recycle task spawns onto
    // the runtime; current_thread loses the reactor between block_on
    // calls and panics on Pool drop.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();

    let mut group = c.benchmark_group("install_add_packages_batch");
    for (pkgs, per_pkg, raw_size) in [(3, 50, 0), (10, 50, 0), (30, 50, 0), (1, 128, 128 * 1024)] {
        let total = (pkgs * per_pkg) as u64;
        group.throughput(Throughput::Elements(total));
        group.sample_size(20);
        let name = if raw_size == 0 {
            format!("{pkgs}pkg_{per_pkg}res")
        } else {
            format!("captured_{per_pkg}res_{raw_size}bytes")
        };
        group.bench_function(name, |b| {
            b.iter_batched(
                || {
                    // Build the ExtractedPackage payloads outside the timer
                    // (they're identical work each iter; the timed code
                    // is just SQLite + CAS writes).
                    let temp = TempDir::new().unwrap();
                    let cfg = StorageConfig {
                        cache_dir: temp.path().join("cache"),
                        packages_dir: temp.path().join("packages"),
                        max_cache_size: "1GB".to_string(),
                        connection_pool_size: 4,
                        fhir_cache_compat: false,
                    };
                    let storage = runtime.block_on(UnifiedStorage::new(cfg)).unwrap();
                    let mut packages = runtime.block_on(common::build_extracted_packages(
                        per_pkg,
                        pkgs,
                        temp.path(),
                    ));
                    if raw_size != 0 {
                        for package in &mut packages {
                            for resource in &mut package.resources {
                                resource.content["description"] = "x".repeat(raw_size).into();
                                package.raw_bytes.insert(
                                    resource.file_path.clone(),
                                    serde_json::to_vec(&resource.content).unwrap(),
                                );
                            }
                        }
                    }
                    (temp, storage, packages)
                },
                |(temp, storage, packages)| {
                    runtime.block_on(async move {
                        storage.add_packages_batch(packages).await.unwrap();
                        // Drop storage inside the runtime so deadpool's
                        // recycle task has a reactor.
                        drop(storage);
                        black_box(temp)
                    });
                },
                BatchSize::PerIteration,
            );
        });
    }
    group.finish();
}

criterion_group!(benches, bench_batch_index);
criterion_main!(benches);
