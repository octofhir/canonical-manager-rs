//! Canonical-URL resolve benchmarks.
//!
//! Pre-populates a SQLite-backed storage with synthetic packages, then
//! measures exact and prefix reads over known URLs and missing keys.
//!
//! Run with `cargo bench --bench resolve`. To include the trigram index,
//! run `cargo bench --bench resolve --features fuzzy-search`.

mod common;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use std::hint::black_box;

fn bench_resolve(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();

    let fixture = runtime.block_on(common::build_fixture(50, 20)); // 1000 resources
    let urls: Vec<String> = fixture.urls.clone();

    let mut group = c.benchmark_group("resolve_find_resource");
    group.throughput(Throughput::Elements(1));
    let mut idx = 0usize;
    group.bench_function("hit", |b| {
        b.iter(|| {
            let url = &urls[idx % urls.len()];
            idx = idx.wrapping_add(1);
            runtime.block_on(async {
                let r = fixture.storage.find_resource(url).await.unwrap();
                black_box(r);
            });
        });
    });
    group.bench_function("miss", |b| {
        b.iter(|| {
            runtime.block_on(async {
                let r = fixture
                    .storage
                    .find_resource("http://example.com/does/not/exist")
                    .await
                    .unwrap();
                black_box(r);
            });
        });
    });
    group.bench_function("prefix_hit", |b| {
        b.iter(|| {
            let url = &urls[idx % urls.len()];
            idx = idx.wrapping_add(1);
            black_box(
                runtime
                    .block_on(fixture.storage.find_by_base_url(url))
                    .unwrap(),
            );
        });
    });
    group.bench_function("prefix_miss", |b| {
        b.iter(|| {
            let result = runtime.block_on(
                fixture
                    .storage
                    .find_by_base_url("http://example.com/StructureDefinition/absent"),
            );
            black_box(result.unwrap());
        });
    });
    group.finish();

    // SqliteStorage's deadpool Pool spawns a recycle task on drop; that
    // task needs the Tokio runtime to be alive. Drop fixture inside
    // a block_on so the reactor is still running.
    runtime.block_on(async move {
        drop(fixture);
    });

    #[cfg(feature = "fuzzy-search")]
    bench_fuzzy(c);
}

#[cfg(feature = "fuzzy-search")]
fn bench_fuzzy(c: &mut Criterion) {
    use octofhir_canonical_manager::fuzzy::NGramIndex;

    let urls = (0..5000)
        .map(|i| format!("https://example.org/fhir/StructureDefinition/Patient-Profile-{i:05}"))
        .collect::<Vec<_>>();
    let queries = (0..20)
        .map(|i| {
            format!(
                "https://example.org/fhir/StructureDefinition/Patient-Prfile-{:05}",
                i * 199
            )
        })
        .collect::<Vec<_>>();
    let mut group = c.benchmark_group("fuzzy_canonicals");
    group.throughput(Throughput::Elements(urls.len() as u64));
    group.bench_function("build_5000", |b| {
        b.iter(|| NGramIndex::build_from_urls(black_box(&urls).iter().cloned()))
    });
    let index = NGramIndex::build_from_urls(urls);
    group.throughput(Throughput::Elements(queries.len() as u64));
    group.bench_function("top_20", |b| {
        b.iter(|| {
            for query in &queries {
                black_box(index.query(black_box(query), 20));
            }
        })
    });
    group.finish();
}

criterion_group!(benches, bench_resolve);
criterion_main!(benches);
