//! Frozen installs never invoke the registry resolver. Validate the complete
//! snapshot first, then verify every missing archive outside the live store.
use crate::{
    CanonicalManager, PackageSpec, Result,
    installed::{check_graph, drift},
    store::{LockedPackage, Lockfile},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
};
use url::Url;

pub(super) fn public_url(raw: &str) -> Option<String> {
    let url = Url::parse(raw).ok()?;
    (matches!(url.scheme(), "https" | "http")
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none())
    .then(|| url.to_string())
}

fn key(package: &LockedPackage) -> String {
    format!("{}@{}", package.name, package.version)
}

fn allowed_source(registry: &crate::RegistryConfig, pin: &LockedPackage) -> bool {
    let raw = pin.resolved.as_str();
    if public_url(raw).as_deref() != Some(raw) {
        return false;
    }
    let Ok(url) = Url::parse(raw) else {
        return false;
    };
    std::iter::once(&registry.url)
        .chain(&registry.fallbacks)
        .chain(registry.extra.iter().map(|r| &r.url))
        .filter_map(|s| Url::parse(s).ok())
        .any(|base| {
            // The official NPM index serves archives from this exact HTTPS
            // endpoint. This exception does not trust other paths or mirrors.
            (base.as_str() == "https://packages.fhir.org/"
                && raw
                    == format!(
                        "https://packages.simplifier.net/{}/{}",
                        pin.name, pin.version
                    ))
                || base.origin() == url.origin()
                    && url
                        .path()
                        .starts_with(&format!("{}/", base.path().trim_end_matches('/')))
        })
}

impl CanonicalManager {
    /// Make a plan using the lock alone. Do not resolve any version using live metadata.
    fn frozen_plan<'a>(
        &self,
        requested: &[PackageSpec],
        lock: &'a Lockfile,
        current: &Lockfile,
    ) -> Result<Vec<&'a LockedPackage>> {
        if lock.version != Lockfile::CURRENT_VERSION {
            return Err(drift("Unsupported fcm.lock version"));
        }
        let by_key: BTreeMap<_, _> = lock.packages.iter().map(|p| (key(p), p)).collect();
        let mut needed = Vec::new();
        for spec in requested {
            let id = format!("{}@{}", spec.name, spec.version);
            let pin = by_key
                .get(&id)
                .ok_or_else(|| drift(format!("{id} is missing from fcm.lock")))?;
            if spec.url.as_ref().is_some_and(|url| url != &pin.resolved) {
                return Err(drift(format!("{id}: explicit URL differs from fcm.lock")));
            }
            needed.push(id);
        }
        let mut reachable = HashSet::new();
        while let Some(id) = needed.pop() {
            if reachable.insert(id.clone()) {
                needed.extend(by_key[&id].dependencies.iter().cloned());
            }
        }
        let present: BTreeMap<_, _> = current.packages.iter().map(|p| (key(p), p)).collect();
        for (id, stored) in &present {
            let pin = by_key
                .get(id)
                .ok_or_else(|| drift(format!("{id}: installed but absent from fcm.lock")))?;
            if stored.integrity != pin.integrity {
                return Err(drift(format!("{id}: integrity differs from fcm.lock")));
            }
            if stored != pin {
                return Err(drift(format!(
                    "{id}: installed package differs from fcm.lock"
                )));
            }
        }
        let mut missing = Vec::new();
        for (id, pin) in by_key {
            if present.contains_key(&id) {
                continue;
            }
            if !reachable.contains(&id) {
                return Err(drift(format!(
                    "{id}: missing from store and outside requested graph"
                )));
            }
            if self.find_local_package(&pin.name, &pin.version).is_some() {
                return Err(drift(format!(
                    "{id}: cannot verify a missing local override"
                )));
            }
            if !allowed_source(&self.config.registry, pin) {
                return Err(drift(format!(
                    "{id}: expected a locked public artifact URL on a configured registry"
                )));
            }
            let valid = pin
                .integrity
                .strip_prefix("sha512-")
                .and_then(|s| STANDARD.decode(s).ok())
                .is_some_and(|v| v.len() == 64);
            if !valid {
                return Err(drift(format!("{id}: invalid SHA-512 integrity")));
            }
            if pin.fhir_version.as_deref().is_none_or(str::is_empty) {
                return Err(drift(format!("{id}: missing FHIR version")));
            }
            let mut names = HashSet::new();
            for dep in &pin.dependencies {
                if !names.insert(crate::installed::split_id(dep)?.0) {
                    return Err(drift(format!("{id}: conflicting dependency versions")));
                }
            }
            missing.push(pin);
        }
        Ok(missing)
    }

    pub(super) async fn install_frozen(
        &self,
        requested: &[PackageSpec],
        root: &Path,
    ) -> Result<()> {
        if !root.join(Lockfile::FILE_NAME).is_file() {
            return Err(drift(
                "A committed fcm.lock is required for a frozen install",
            ));
        }
        if self.pkg_store_dyn.is_some() {
            return Err(drift("Frozen installs require the SQLite package store"));
        }
        let mut lock = Lockfile::load_or_empty(root).await?;
        check_graph(&lock)?;
        lock.canonicalise();
        let mut current = self.build_lockfile().await?;
        current.canonicalise();
        let missing = self.frozen_plan(requested, &lock, &current)?;
        if !missing.is_empty() {
            #[cfg(all(feature = "http", feature = "sqlite"))]
            self.restore_locked(root, &lock, &current, missing).await?;
            #[cfg(not(all(feature = "http", feature = "sqlite")))]
            return Err(drift("Frozen downloads require HTTP and SQLite features"));
        }
        self.assert_lockfile_unchanged(root).await
    }

    #[cfg(all(feature = "http", feature = "sqlite"))]
    async fn restore_locked(
        &self,
        root: &Path,
        lock: &Lockfile,
        current: &Lockfile,
        missing: Vec<&LockedPackage>,
    ) -> Result<()> {
        use crate::installed::split_id;
        use crate::registry::{PackageDownload, PackageMetadata};
        let registry = self
            .registry_client
            .as_ref()
            .ok_or_else(|| drift("Frozen downloads require an HTTP registry"))?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(self.config.registry.timeout))
            .build()?;
        let cache = self.config.get_expanded_storage_config().cache_dir;
        let staging = tempfile::Builder::new()
            .prefix("fcm-frozen-")
            .tempdir_in(cache)?;
        let mut extracts = Vec::new();
        let mut downloads = Vec::new();
        for (index, pin) in missing.iter().enumerate() {
            let id = key(pin);
            let path = staging.path().join(format!("{index}.tgz"));
            download_locked(&client, pin, &path).await?;
            let mut dependencies = std::collections::HashMap::new();
            for dep in &pin.dependencies {
                let (n, v) = split_id(dep)?;
                dependencies.insert(n.to_owned(), v.to_owned());
            }
            let download = PackageDownload {
                spec: PackageSpec {
                    name: pin.name.clone(),
                    version: pin.version.clone(),
                    url: Some(pin.resolved.clone()),
                    priority: 1,
                },
                file_path: path,
                metadata: PackageMetadata {
                    name: pin.name.clone(),
                    version: pin.version.clone(),
                    dependencies,
                    fhir_version: pin.fhir_version.clone().unwrap_or_default(),
                    description: None,
                    canonical_base: None,
                },
            };
            let extracted = self
                .build_extractor(staging.path().join(index.to_string()))
                .extract_package(download.clone())
                .await?;
            let manifest = &extracted.manifest;
            if manifest.name != pin.name || manifest.version != pin.version {
                return Err(drift(format!("{id}: archive manifest identity mismatch")));
            }
            if manifest
                .dependencies
                .iter()
                .any(|(name, v)| download.metadata.dependencies.get(name) != Some(v))
            {
                return Err(drift(format!(
                    "{id}: archive dependencies differ from fcm.lock"
                )));
            }
            if let Some(versions) = &manifest.fhir_versions
                && !versions.is_empty()
                && !versions.contains(&download.metadata.fhir_version)
            {
                return Err(drift(format!(
                    "{id}: archive FHIR version differs from fcm.lock"
                )));
            }
            extracts.push(extracted);
            downloads.push(download);
        }
        // No store writes until every archive has passed. Acquire in sorted order
        // without recursive calls and detect a concurrent update before committing.
        let mut guards = Vec::new();
        for pin in missing {
            guards.push(self.acquire_install_lock(&pin.name, &pin.version).await?);
        }
        let mut disk = Lockfile::load_or_empty(root).await?;
        disk.canonicalise();
        let mut state = self.build_lockfile().await?;
        state.canonicalise();
        if &disk != lock || &state != current {
            return Err(drift(
                "The lockfile or store changed during a frozen install",
            ));
        }
        for download in &downloads {
            registry.store_in_cas(&download.file_path).await?;
        }
        self.storage.add_packages_batch(extracts).await?;
        self.invalidate_indexes();
        for download in &downloads {
            self.record_provenance_after_install(&download.spec, download)
                .await;
        }
        Ok(())
    }
}

#[cfg(all(feature = "http", feature = "sqlite"))]
async fn download_locked(client: &reqwest::Client, pin: &LockedPackage, path: &Path) -> Result<()> {
    use sha2::{Digest, Sha512};
    use tokio::io::AsyncWriteExt;
    let id = key(pin);
    let mut response = client
        .get(&pin.resolved)
        .send()
        .await
        .map_err(reqwest::Error::without_url)?;
    if !response.status().is_success() {
        return Err(drift(format!(
            "{id}: locked archive returned HTTP {}",
            response.status()
        )));
    }
    let mut file = tokio::fs::File::create(path).await?;
    let mut hash = Sha512::new();
    let mut size = 0;
    while let Some(bytes) = response
        .chunk()
        .await
        .map_err(reqwest::Error::without_url)?
    {
        size += bytes.len() as u64;
        if size > crate::registry_clients::MAX_TARBALL_BYTES {
            return Err(drift(format!(
                "{id}: locked archive exceeds the download limit"
            )));
        }
        hash.update(&bytes);
        file.write_all(&bytes).await?;
    }
    file.flush().await?;
    if format!("sha512-{}", STANDARD.encode(hash.finalize())) != pin.integrity {
        return Err(drift(format!("{id}: archive integrity mismatch")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn official_artifact_host_is_scoped_to_the_exact_package() {
        let official = crate::RegistryConfig::default();
        let custom = crate::RegistryConfig {
            url: "https://mirror.example".into(),
            fallbacks: vec![],
            ..Default::default()
        };
        let mut pin = LockedPackage {
            name: "hl7.fhir.us.core".into(),
            version: "9.0.0".into(),
            resolved: "https://packages.simplifier.net/hl7.fhir.us.core/9.0.0".into(),
            integrity: String::new(),
            dependencies: vec![],
            fhir_version: None,
        };
        assert!(allowed_source(&official, &pin));
        assert!(!allowed_source(&custom, &pin));
        for url in [
            "http://packages.simplifier.net/hl7.fhir.us.core/9.0.0",
            "https://packages.simplifier.net:8443/hl7.fhir.us.core/9.0.0",
            "https://packages.simplifier.net.example/hl7.fhir.us.core/9.0.0",
            "https://packages.simplifier.net/hl7.fhir.us.core/6.1.0",
            "https://packages.simplifier.net/other/9.0.0",
            "https://packages.simplifier.net/hl7.fhir.us.core/9.0.0/archive",
            "https://packages.simplifier.net/hl7.fhir.us.core/9.0.0?signature=test",
            "https://packages.simplifier.net/hl7.fhir.us.core/9.0.0#fragment",
            "https://user@packages.simplifier.net/hl7.fhir.us.core/9.0.0",
        ] {
            pin.resolved = url.into();
            assert!(!allowed_source(&official, &pin), "{url}");
        }
    }
}
