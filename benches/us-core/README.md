# Local US Core package load and canonical lookup

This benchmark asks how long a local reader takes to load an extracted guide,
read every resource once, and then repeatedly resolve a fixed set of URLs.
It exercises the public Rust API and the [HL7 community FHIR Package Loader](https://github.com/FHIR/fhir-package-loader).
It requires no patient data, terminology server or registry during measurement.

Read the [latest exact lookup results](reads.md) for the current baseline.
The [earlier package loading measurements](#recorded-package-loading-runs)
use the same workloads with different revisions.

## Reproduce

To repeat the Linux comparison on GitHub, open the
[US Core benchmark workflow](https://github.com/octofhir/canonical-manager-rs/actions/workflows/us-core-linux.yml)
and select **Run workflow**. The manual job checks the registry archive's
SHA-256 before extraction and runs all seven modes on one Ubuntu runner.
Download the `us-core-linux` artifact within 14 days for the raw samples,
environment and medians. The job does not commit results.

### Run locally

Use a Rust toolchain supporting edition 2024, Node.js 24, npm, Git and a POSIX shell.
Prepare the release worker and pinned JS dependencies from the repository root.
The setup uses the workspace `Cargo.lock` as a starting point and runs `npm ci`
with lifecycle scripts disabled. All benchmark artifacts live in `target/us-core`.

~~~sh
sh benches/us-core/prepare.sh
node benches/us-core/run.mjs
~~~

To compare the current library with the version before the exact lookup
change, also run these commands. The baseline script needs the commit in
[`baseline.sha`](baseline.sha) in local Git history. It builds an archive of that tree
using the current worker, leaving the checkout and current executable alone.

~~~sh
sh benches/us-core/baseline.sh
COMPARE_BASELINE=1 node benches/us-core/run.mjs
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
10 measured rounds (14 with the baseline) and three timed passes per warm workload.

## Method

- Copy the top-level JSON resources, `package.json` and `.index.json` into a
  private cache. Check that the index lists exactly 211 distinct canonical
  resources, including 63 StructureDefinitions. Keep the manifest unchanged.
  Examples and transitive dependencies are outside this workload.
- Rotate worker order in each round. Use fresh processes, home directories
  and databases. Discard the entire first round. Filesystem caches may stay
  warm. Process startup, runtime setup, imports and fixture copying are untimed.
- Measure construction and loading separately from the first full pass.
  Both Rust builds use the SQLite feature, two Tokio worker threads and the
  default `durable_writes = true`. They write a persistent SQLite index and
  file-backed content store. This fixture's 211 resource files total
  8,498,812 bytes, within the new 16 MiB limit for keeping original bytes
  during local indexing.
  The JS loader uses an in-memory SQL.js metadata database, a disk package
  cache and `optimize()`. Its registry adapter returns the specified version
  without downloading anything.
- Resolve full resource JSON by URL, sequentially, in filename order. Check the
  URL in every timed lookup. After the first pass, compare every complete
  result to its parsed source file outside the timer. After each Rust process
  exits, verify that its store contains the original bytes for all 211
  resources by SHA-256. Any mismatch aborts. This checks content after a
  normal exit. Crash recovery and power loss are outside the test.
- Run a warm-up pass before timing the profiles and again before timing the
  entire guide. Divide each elapsed time by the number of passes, then take
  the median across rounds. A warm pass still incurs misses if the working
  set exceeds cache capacity.

## What each worker returns

| Worker | Public API and cache policy |
| --- | --- |
| rustBefore, rustFitBefore | Pre-optimization builds of rust and rustFit, respectively. |
| rust | `CanonicalManager::resolve` produces an owned resource and package metadata. |
| rustFit | `manager.resolution_cache(211).resolve` returns a shared `Arc` after the first read of each key. |
| js | `findResourceJSON` uses the default 200-entry resource cache and returns a reference. |
| jsFit | `findResourceJSON` with `resourceCacheSize` set to 211 can keep the complete guide resident. |
| jsClone | `findResourceJSON` with `SafeMode.CLONE` copies the JSON for callers that mutate it. Capacity is 200. |

The 211-entry configurations compare repeated read-only requests when the
whole working set fits. A Rust cache hit reuses a resolved result by URL.
The JS loader still queries metadata to find the resource path. The default
JS cache can evict every entry in a 211-item sequential loop. The default
Rust manager performs storage reads and materializes an owned result.
These workloads do not measure concurrent requests, edits, memory use,
validation, network installation or end-to-end application performance.

## Recorded package loading runs

These earlier runs compare the package loader with `f19cbc4`. To reproduce
them, use the revision linked for each run and its original benchmark
scripts. The current baseline already includes the package loading changes.

The package loading comparison measures several changes together. The loader
reads indexed files concurrently and can reuse original bytes during indexing.
SQLite also reuses prepared statements. On macOS, the content store groups
the device flush for files already synced on the same device. See
[Darwin fcntl(2)](https://github.com/apple-oss-distributions/xnu/blob/main/bsd/man/man2/fcntl.2#L229-L244).
The result cannot isolate the contribution of each change or predict the
effect on a different operating system.

Compare workers **within each run**. The operating system, processor and disk
differ between machines. The Rust load time includes a durable SQLite index
and file store. The JS loader builds an in-memory metadata index.
All times are medians for one complete pass. Load and first pass are separate.

### Linux x86-64

The [GitHub Actions run](https://github.com/octofhir/canonical-manager-rs/actions/runs/49160869253)
used Ubuntu 24.04 on a hosted runner reporting an AMD EPYC 7763.
The [raw samples](results-linux.json) compare
[f19cbc4](https://github.com/octofhir/canonical-manager-rs/commit/f19cbc44aa038040e8f8bb6ea312c901e84977f5)
with [87a9372](https://github.com/octofhir/canonical-manager-rs/commit/87a9372e96e53ca67cd6dc30fa22964cf56cd25f).
The library source digest, input digest, Rust 1.100.0, Node.js 24.16.0
and loader 2.3.0 match the macOS run. All seven workers returned the expected
JSON in all 14 measured rounds. Every Rust store contained all 211 original
resource payloads after each run.

| Worker | Load local package | First 211 URLs | Warm 63 profiles | Warm 211 URLs |
| --- | ---: | ---: | ---: | ---: |
| rustBefore | 135.4 ms | 95.8 ms | 49.48 ms | 92.40 ms |
| rust | 136.5 ms | 95.2 ms | 48.16 ms | 93.53 ms |
| js | 251.4 ms | 109.6 ms | 12.32 ms | 80.24 ms |
| rustFitBefore | 135.5 ms | 86.7 ms | 8.18 µs | 33.77 µs |
| rustFit | 136.5 ms | 107.1 ms | 8.00 µs | 32.84 µs |
| jsFit | 247.9 ms | 108.2 ms | 12.42 ms | 33.64 ms |
| jsClone | 246.4 ms | 167.8 ms | 46.19 ms | 126.10 ms |

On this runner the default Rust manager loaded the package faster than the
default JS loader in all 14 rounds. JS completed both warm workloads faster
with default settings. With 211 entries, the Rust cache served the entire
warm guide in 32.84 µs. Filling that cache on the first pass took 107.1 ms,
up from 86.7 ms in the earlier build.

The Linux measurements show no improvement in the default Rust load time
between revisions. The median increased by 0.8%, and the newer build loaded
faster in five of 14 rounds. Linux continues to sync each file individually.
The grouped device flush applies only on macOS.

### macOS arm64

Apple M1, macOS arm64, Rust 1.100.0 release, Node.js 24.16.0 and
FHIR Package Loader 2.3.0. [Raw samples](results.json) compare
[f19cbc4](https://github.com/octofhir/canonical-manager-rs/commit/f19cbc44aa038040e8f8bb6ea312c901e84977f5) with
[517a894](https://github.com/octofhir/canonical-manager-rs/commit/517a8942c61a90c4f5b21f3012e94da68d258a3a)
across 14 measured rounds. Every worker matched the original JSON for every
URL. Both Rust versions preserved all 211 resource payloads byte for byte.

| Worker | Load local package | First 211 URLs | Warm 63 profiles | Warm 211 URLs |
| --- | ---: | ---: | ---: | ---: |
| rustBefore | 915.0 ms | 55.9 ms | 31.61 ms | 53.64 ms |
| rust | 98.1 ms | 55.8 ms | 32.53 ms | 54.40 ms |
| js | 143.3 ms | 74.9 ms | 6.44 ms | 50.07 ms |
| rustFitBefore | 913.7 ms | 52.8 ms | 5.97 µs | 19.93 µs |
| rustFit | 96.5 ms | 54.3 ms | 5.88 µs | 19.66 µs |
| jsFit | 136.3 ms | 74.8 ms | 5.77 ms | 18.19 ms |
| jsClone | 135.7 ms | 113.4 ms | 28.76 ms | 78.34 ms |

On this machine, the median Rust package load fell from 915.0 ms to
98.1 ms (89.3% less time). The first full read took about 56 ms with
either Rust build. The default JS loader completed the warm profile
sweep faster than the default Rust manager. Rust's microsecond results
require the opt-in cache and repeated reads of resident keys. These
measurements are specific to this guide, machine and storage configuration.
