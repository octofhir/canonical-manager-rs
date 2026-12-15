//! Dependency graph validation reads the stored manifest, never a mutable registry
//! or an already materialised directory.
use crate::{CanonicalManager, FcmError, Result, error::StorageError, store::Lockfile};
use std::collections::HashSet;

pub(super) fn drift(details: impl Into<String>) -> FcmError {
    FcmError::Storage(StorageError::LockfileDrift {
        details: details.into(),
    })
}

pub(super) fn split_id(id: &str) -> Result<(&str, &str)> {
    let Some((name, version)) = id.split_once('@') else {
        return Err(drift("Expected name@version in dependency graph"));
    };
    for field in [name, version] {
        if field.is_empty()
            || matches!(field, "." | "..")
            || !field
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._+-".contains(&b))
        {
            return Err(drift("Unsafe package identifier in dependency graph"));
        }
    }
    Ok((name, version))
}

/// NPM indexes such as packages.fhir.org can omit dependencies present in
/// package/package.json. Follow the same union we persist and verify offline.
pub(super) fn archive_dependencies(
    download: &crate::registry::PackageDownload,
    extracted: &crate::package::ExtractedPackage,
) -> Result<Vec<(String, String)>> {
    let mut deps = std::collections::BTreeMap::new();
    for (name, version) in download
        .metadata
        .dependencies
        .iter()
        .chain(&extracted.manifest.dependencies)
    {
        split_id(&format!("{name}@{version}"))?;
        if let Some(previous) = deps.insert(name, version)
            && previous != version
        {
            return Err(drift(format!(
                "{}@{}: conflicting dependency {name} in registry and archive",
                extracted.name, extracted.version
            )));
        }
    }
    Ok(deps
        .into_iter()
        .map(|(n, v)| (n.clone(), v.clone()))
        .collect())
}

pub(super) fn check_graph(lock: &Lockfile) -> Result<()> {
    let mut keys = HashSet::new();
    for p in &lock.packages {
        let id = format!("{}@{}", p.name, p.version);
        split_id(&id)?;
        if !keys.insert(id.clone()) {
            return Err(drift(format!("Duplicate package {id}")));
        }
    }
    for p in &lock.packages {
        for dep in &p.dependencies {
            split_id(dep)?;
            if !keys.contains(dep) {
                return Err(drift(format!(
                    "{}@{} requires missing package {dep}",
                    p.name, p.version
                )));
            }
        }
    }
    Ok(())
}

impl CanonicalManager {
    /// Check the requested package and its full dependency graph without network access.
    /// Requires the bundled SQLite store, which retains installed manifests.
    pub async fn assert_package_complete(&self, name: &str, version: &str) -> Result<()> {
        if self.pkg_store_dyn.is_some() {
            return Err(drift(
                "Package graph verification requires stored SQLite manifests",
            ));
        }
        let mut stack = vec![format!("{name}@{version}")];
        let mut visited = HashSet::new();
        while let Some(id) = stack.pop() {
            if !visited.insert(id.clone()) {
                continue;
            }
            let (n, v) = split_id(&id)?;
            if !self.has_package_via_store(n, v).await? {
                return Err(drift(format!("Missing installed package {id}")));
            }
            stack.extend(self.stored_dependencies(n, v).await?);
        }
        Ok(())
    }

    /// Check all installed package identities and dependency edges without network access.
    /// An installed local override does not require registry provenance.
    pub async fn assert_store_complete(&self) -> Result<()> {
        if self.pkg_store_dyn.is_some() {
            return Err(drift(
                "Package graph verification requires stored SQLite manifests",
            ));
        }
        check_graph(&self.build_lockfile().await?)
    }

    /// A registry may supply extra edges. Neither source can hide dangling edges
    /// from the other. Custom stores have no manifest API and keep legacy behavior.
    pub(super) async fn stored_dependencies(
        &self,
        name: &str,
        version: &str,
    ) -> Result<Vec<String>> {
        #[cfg(feature = "sqlite")]
        if let Some(store) = self.storage.sqlite_backend() {
            let manifest = store.package_manifest(name, version).await?;
            let mut deps: Vec<_> = manifest
                .dependencies
                .into_iter()
                .map(|(n, v)| format!("{n}@{v}"))
                .collect();
            if let Some(record) = store.get_install_provenance(name, version).await? {
                deps.extend(record.dependencies);
            }
            deps.sort_unstable();
            deps.dedup();
            return Ok(deps);
        }
        let _ = (name, version);
        Ok(Vec::new())
    }
}
