# Local US Core package load and canonical lookup

This benchmark asks how long a local reader takes to load an extracted guide,
read every resource once, and then repeatedly resolve a fixed set of URLs.
It exercises the public Rust API and the [HL7 community FHIR Package Loader](https://github.com/FHIR/fhir-package-loader).
It requires no patient data, terminology server or registry during measurement.

## Reproduce

Use a Rust toolchain supporting edition 2024, Node.js 24, npm, Git and a POSIX shell.
Prepare the release worker and pinned JS dependencies from the repository root.
The setup uses the workspace `Cargo.lock` as a starting point and runs `npm ci`
with lifecycle scripts disabled. All benchmark artifacts live in `target/us-core`.

~~~sh
sh benches/us-core/prepare.sh
node benches/us-core/run.mjs
~~~

The default input is `~/.fhir/packages/hl7.fhir.us.core#7.0.0/package`.
You can pass a different path to the extracted package directory as the first
argument. To get the fixture without modifying your shared cache, run the
following after preparation.

~~~sh
mkdir -p target/us-core/download
curl -fsSL https://packages.fhir.org/hl7.fhir.us.core/7.0.0 -o target/us-core/download/us-core.tgz
tar -xzf target/us-core/download/us-core.tgz -C target/us-core/download package
node benches/us-core/run.mjs target/us-core/download/package
~~~

The driver checks an SHA-256 digest of sorted filenames and unmodified JSON
bytes. The registry archive used here had SHA-256
`f47243e558b0a91104a2f80d4269d974d89862227e62ca2068f5bc4cba625737`.

Re-run preparation after source changes. The driver writes the environment,
input and library digests, per-round measurements and medians in milliseconds
to `target/us-core/results.json`. Set `ROUNDS` and `PASSES` to override the default
10 measured rounds and three timed passes per warm workload.

## Method

- Copy the top-level JSON resources, `package.json` and `.index.json` into a
  private cache. Check that the index lists exactly 211 distinct canonical
  resources, including 63 StructureDefinitions. Keep the manifest unchanged.
  Examples and transitive dependencies are outside this workload.
- Rotate worker order in each round. Use fresh processes, home directories
  and databases. Discard the entire first round. Filesystem caches may stay
  warm. Process startup, runtime setup, imports and fixture copying are untimed.
- Measure construction and loading separately from the first full pass.
  The Rust manager writes a persistent SQLite index and content store.
  The JS loader uses an in-memory SQL.js metadata database, a disk package
  cache and `optimize()`. Its registry adapter returns the specified version
  without downloading anything.
- Resolve full resource JSON by URL, sequentially, in filename order. Check the
  URL in every timed lookup. After the first pass, compare every complete
  result to its parsed source file outside the timer. Any mismatch aborts.
- Run a warm-up pass before timing the profiles and again before timing the
  entire guide. Divide each elapsed time by the number of passes, then take
  the median across rounds. A warm pass still incurs misses if the working
  set exceeds cache capacity.

## What each worker returns

| Worker | Public API and cache policy |
| --- | --- |
| rust | `CanonicalManager::resolve` produces an owned resource and package metadata. |
| rustFit | `manager.resolution_cache(211).resolve` returns a shared `Arc` after the first read of each key. |
| js | `findResourceJSON` uses the default 200-entry resource cache and returns a reference. |
| jsFit | `findResourceJSON` with `resourceCacheSize` set to 211 can keep the complete guide resident. |
| jsClone | `findResourceJSON` with `SafeMode.CLONE` copies the JSON for callers that mutate it. Capacity is 200. |

The two 211-entry configurations compare repeated read-only requests when the
whole working set fits. A Rust cache hit reuses a resolved result by URL.
The JS loader still queries metadata to find the resource path. The default
JS cache can evict every entry in a 211-item sequential loop. The default
Rust manager performs storage reads and materializes an owned result.
These workloads do not measure concurrent requests, edits, memory use,
validation, network installation or end-to-end application performance.

## Recorded run

Apple M1, macOS arm64, Rust 1.100.0 release, Node.js 24.16.0 and
FHIR Package Loader 2.3.0. [Raw samples](results.json) were collected
with [54362b5](https://github.com/octofhir/canonical-manager-rs/commit/54362b503463ea268849653082a16210e5e09cf1).
All five workers matched the source JSON for every URL in every round.
Numbers are medians for **one whole pass**. Load and first pass are separate.

| Worker | Load local package | First 211 URLs | Warm 63 profiles | Warm 211 URLs |
| --- | ---: | ---: | ---: | ---: |
| rust | 889.8 ms | 55.8 ms | 31.65 ms | 52.99 ms |
| js | 136.6 ms | 75.9 ms | 6.13 ms | 50.11 ms |
| rustFit | 904.9 ms | 53.9 ms | 5.90 µs | 19.86 µs |
| jsFit | 141.3 ms | 75.7 ms | 5.63 ms | 17.44 ms |
| jsClone | 141.3 ms | 113.7 ms | 28.47 ms | 78.42 ms |

The JS loader initialized faster on this machine. Rust's opt-in cache paid
the lookup and parsing cost on its first pass. Its microsecond timings
apply only to repeated reads of the same resident keys. An application that
opens a package for a single scan should consider both of the first two
columns. Results can vary with machine load, the filesystem and the
proportion of URLs that fit in memory.
