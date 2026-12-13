//! Release worker. The driver provides a fresh working directory for each run.
use octofhir_canonical_manager::{
    CanonicalManager, FcmConfig, Result as ManagerResult, resolver::ResolvedResource,
};
use serde_json::{Value, json};
use std::{borrow::Borrow, env, fs, path::Path, time::Instant};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn measure<R: Borrow<ResolvedResource>>(
    lookup: impl AsyncFn(&str) -> ManagerResult<R>,
    package: &Path,
    rows: &[[String; 3]],
    passes: usize,
) -> Result<(f64, f64, f64)> {
    let sweep = async |urls: &[&str], count: usize| -> Result<f64> {
        let start = Instant::now();
        for _ in 0..count {
            for &url in urls {
                let hit = lookup(url).await?;
                assert_eq!(hit.borrow().resource.content["url"], url);
            }
        }
        Ok(start.elapsed().as_secs_f64() * 1000.0 / count as f64)
    };
    let profiles: Vec<_> = rows
        .iter()
        .filter(|row| row[1] == "StructureDefinition")
        .map(|row| row[0].as_str())
        .collect();
    let all: Vec<_> = rows.iter().map(|row| row[0].as_str()).collect();
    let first_ms = sweep(&all, 1).await?;

    // Verify the complete resource against the fixture outside the timed sweeps.
    for [url, _, file] in rows {
        let expected: Value = serde_json::from_slice(&fs::read(package.join(file))?)?;
        let hit = lookup(url).await?;
        assert!(
            hit.borrow().resource.content == expected,
            "content mismatch: {url}"
        );
    }

    sweep(&profiles, 1).await?;
    let profiles_ms = sweep(&profiles, passes).await?;
    sweep(&all, 1).await?;
    let all_ms = sweep(&all, passes).await?;
    Ok((first_ms, profiles_ms, all_ms))
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let cache = env::args().nth(1).ok_or("expected cache directory")?;
    let passes: usize = env::args().nth(2).ok_or("expected pass count")?.parse()?;
    let mode = env::args().nth(3).ok_or("expected worker mode")?;
    let package = Path::new(&cache).join("hl7.fhir.us.core#7.0.0/package");
    let rows: Vec<[String; 3]> =
        serde_json::from_slice(&fs::read(Path::new(&cache).join("queries.json"))?)?;
    let mut config = FcmConfig::default();
    config.storage.cache_dir = env::current_dir()?.join("cache");
    config.storage.packages_dir = env::current_dir()?.join("packages");

    let start = Instant::now();
    let manager = CanonicalManager::new(config).await?;
    manager.load_from_directory(&package, None).await?;
    let shared = (mode == "rustFit").then(|| manager.resolution_cache(rows.len()));
    let load_ms = start.elapsed().as_secs_f64() * 1000.0;
    let (first_ms, profiles_ms, all_ms) = if let Some(cache) = shared {
        measure(
            async |url| cache.resolve(url).await,
            &package,
            &rows,
            passes,
        )
        .await?
    } else {
        measure(
            async |url| manager.resolve(url).await,
            &package,
            &rows,
            passes,
        )
        .await?
    };
    let record = json!({
        "loadMs": load_ms,
        "firstMs": first_ms,
        "profilesMs": profiles_ms,
        "allMs": all_ms,
        "verified": rows.len(),
    });
    fs::write("result.json", serde_json::to_vec(&record)?)?;
    Ok(())
}
