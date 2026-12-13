# Exact canonical reads from US Core 7.0.0

This comparison measures the default `CanonicalManager::resolve` path before
and after [f977471](https://github.com/octofhir/canonical-manager-rs/commit/f97747171339fdbed9cc8af329285a8e603709d6).
The baseline [38f57c8](https://github.com/octofhir/canonical-manager-rs/commit/38f57c8688338e6f9a1b28e22467547c7a99001b)
already includes the [package loading improvements](README.md#recorded-package-loading-runs).

For repeated reads of all 211 URLs, the default manager took **20.6% less
time on macOS** and **22.9% less on Linux**. The first pass took about 25%
less time on both machines. Median package load times differed by less than
1% between the two default Rust builds on each machine.

For an exact canonical match, SQLite now returns the selected row and its
content address together. This removes a second query per lookup. The caller
still owns a freshly parsed resource on every read. The resolver also copies
fewer strings and validates UTF-8 once per document. The benchmark measures
these changes together. Both builds use the same durable write settings.

## Reading the tables

Each time is the median for one **complete pass** over the indicated set.
The first pass starts after loading the package. A warm pass repeats the
same sequence three times per round and reports the mean of those passes.
Compare rows on the same machine. Filesystem caches can stay warm.

The `rust` and `rustBefore` rows use the default manager without a parsed
resource cache. The default `js` loader returns references and caches 200
resources. The working set fits for 63 profiles and exceeds that limit for
211 resources. The `Fit` rows allow all 211 entries to stay resident, and
`jsClone` copies each result. See the [worker definitions](README.md#what-each-worker-returns)
and [reproduction instructions](README.md#reproduce).

Both runs used Rust 1.100.0 release, Node.js 24.16.0 and loader 2.3.0.
The library and fixture digests match across the two runs. In each run, all
seven modes returned the expected JSON for all 211 resources in each of 14
measured rounds. All four Rust modes also preserved the original bytes for
every resource, verified by SHA-256 after each process exited.

## macOS arm64

[Raw samples on Apple M1](reads-macos.json)

| Worker | Load local package | First 211 URLs | Warm 63 profiles | Warm 211 URLs |
| --- | ---: | ---: | ---: | ---: |
| rustBefore | 94.8 ms | 56.9 ms | 31.88 ms | 53.15 ms |
| rust | 95.2 ms | 42.7 ms | 25.73 ms | 42.21 ms |
| js | 134.5 ms | 75.5 ms | 6.60 ms | 49.92 ms |
| rustFitBefore | 95.6 ms | 52.3 ms | 5.97 µs | 19.72 µs |
| rustFit | 99.2 ms | 40.5 ms | 5.98 µs | 19.87 µs |
| jsFit | 141.0 ms | 74.4 ms | 6.08 ms | 18.59 ms |
| jsClone | 135.9 ms | 112.6 ms | 29.59 ms | 76.78 ms |

The default Rust manager took 25.0% less time on the first pass and 20.6%
less on the warm full pass. It completed the warm full pass faster than
the earlier build in 13 of 14 rounds. The default JS loader was faster
on the warm profile pass in all 14 rounds.

## Linux x86-64

[Raw samples on Intel Xeon Platinum 8573C](reads-linux.json) from an
[Ubuntu 24.04 GitHub Actions runner](https://github.com/octofhir/canonical-manager-rs/actions/runs/49163849445).
The earlier package loading run used a different processor.

| Worker | Load local package | First 211 URLs | Warm 63 profiles | Warm 211 URLs |
| --- | ---: | ---: | ---: | ---: |
| rustBefore | 130.1 ms | 89.1 ms | 47.47 ms | 86.03 ms |
| rust | 130.6 ms | 66.8 ms | 39.17 ms | 66.33 ms |
| js | 226.5 ms | 107.6 ms | 8.60 ms | 65.26 ms |
| rustFitBefore | 129.9 ms | 95.6 ms | 7.71 µs | 25.07 µs |
| rustFit | 130.0 ms | 70.9 ms | 7.85 µs | 25.35 µs |
| jsFit | 227.6 ms | 103.7 ms | 8.62 ms | 22.04 ms |
| jsClone | 227.8 ms | 162.9 ms | 38.30 ms | 111.12 ms |

The newer default Rust build completed the first and both warm workloads
faster than the baseline in every measured round. The default JS loader
remained faster on the warm profile pass. The warm full pass was close,
with Rust ahead of JS in six of 14 rounds. The microsecond timings in the
Rust rows require a populated 211-entry cache and callers sharing the
returned resources.
