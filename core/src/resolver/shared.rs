//! Bounded, opt-in sharing of parsed resource bodies for repeated reads.

use super::{ResolvedResource, ResolverCache};
use crate::{CanonicalManager, error::Result};
use lru::LruCache;
use parking_lot::Mutex;
use std::sync::{Arc, Weak};
use tokio::sync::OnceCell;

type Slot = Arc<OnceCell<Arc<ResolvedResource>>>;

struct State {
    generation: Weak<ResolverCache>,
    entries: LruCache<String, Slot>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            generation: Weak::new(),
            entries: LruCache::unbounded(),
        }
    }
}

/// A manager-local LRU of shared, parsed results. Construct with
/// [`CanonicalManager::resolution_cache`]. Keys include the complete requested
/// URL, including any version pin. The capacity counts entries, not bytes.
pub struct ResolutionCache<'a> {
    manager: &'a CanonicalManager,
    capacity: usize,
    state: Mutex<State>,
}

impl CanonicalManager {
    /// Create an independent read cache for a validation run or server.
    /// A capacity of zero disables caching. Manager index invalidation retires
    /// all entries on the next read. Call [`Self::invalidate_indexes`] after
    /// writes through another process or direct storage access.
    ///
    /// ```no_run
    /// use octofhir_canonical_core::CanonicalManager;
    /// async fn read(manager: &CanonicalManager) -> Result<(), Box<dyn std::error::Error>> {
    ///     let cache = manager.resolution_cache(256);
    ///     let profile = cache.resolve("http://hl7.org/fhir/StructureDefinition/Patient").await?;
    ///     println!("{}", profile.resource.resource_type);
    ///     Ok(())
    /// }
    /// ```
    pub fn resolution_cache(&self, capacity: usize) -> ResolutionCache<'_> {
        ResolutionCache {
            manager: self,
            capacity,
            state: Mutex::default(),
        }
    }
}

impl ResolutionCache<'_> {
    /// Resolve with the same policy as [`CanonicalManager::resolve`].
    /// Concurrent readers share initialization of a resident key. Failed
    /// loads can be retried. Only misses enter the manager's metrics.
    pub async fn resolve(&self, url: &str) -> Result<Arc<ResolvedResource>> {
        if self.capacity == 0 {
            return self.manager.resolve(url).await.map(Arc::new);
        }
        let slot = self.slot(url);
        slot.get_or_try_init(|| async { self.manager.resolve(url).await.map(Arc::new) })
            .await
            .cloned()
    }

    fn slot(&self, url: &str) -> Slot {
        // Select the slot while the generation is stable. No locks cross an
        // await, and a late completion only fills its original generation.
        let generation = self.manager.resolver.cache.read();
        let mut state = self.state.lock();
        let token = Arc::downgrade(&generation);
        if !state.generation.ptr_eq(&token) {
            state.entries.clear();
            state.generation = token;
        }
        let entries = &mut state.entries;
        if let Some(slot) = entries.get(url) {
            return Arc::clone(slot);
        }
        // Grow on demand even when callers supply a large capacity.
        if entries.len() >= self.capacity {
            entries.pop_lru();
        }
        let slot = Slot::default();
        entries.put(url.to_owned(), Arc::clone(&slot));
        slot
    }
}
