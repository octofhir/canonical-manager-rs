// Staged next to the pinned dependency by prepare.sh.
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import {
  BasePackageLoader, DiskBasedPackageCache, LoadStatus, SafeMode, createSQLJSPackageDB,
} from "fhir-package-loader";

const [cache, count, mode] = process.argv.slice(2);
const passes = Number(count);
const pkg = join(cache, "hl7.fhir.us.core#7.0.0/package");
const read = file => JSON.parse(readFileSync(file, "utf8"));
const rows = read(join(cache, "queries.json"));
const profiles = rows.filter(row => row[1] === "StructureDefinition").map(row => row[0]);
const all = rows.map(row => row[0]);
const options = { log: () => {} };
if (mode === "jsFit") options.resourceCacheSize = all.length;
if (mode === "jsClone") options.safeMode = SafeMode.CLONE;

// Exact local version only. The clients have no download or build endpoints.
const registry = { resolveVersion: async (_name, version) => version };
const start = performance.now();
const loader = new BasePackageLoader(
  await createSQLJSPackageDB(), new DiskBasedPackageCache(cache, options),
  registry, {}, options,
);
const status = await loader.loadPackage("hl7.fhir.us.core", "7.0.0");
assert.equal(status, LoadStatus.LOADED);
loader.optimize();
const loadMs = performance.now() - start;

const firstMs = sweep(all, 1);
for (const [url, , file] of rows) {
  assert.deepStrictEqual(loader.findResourceJSON(url), read(join(pkg, file)), url);
}

function sweep(urls, n) {
  const start = performance.now();
  for (let pass = 0; pass < n; pass++) {
    for (const url of urls) assert.equal(loader.findResourceJSON(url).url, url);
  }
  return (performance.now() - start) / n;
}

sweep(profiles, 1);
const profilesMs = sweep(profiles, passes);
sweep(all, 1);
const allMs = sweep(all, passes);
writeFileSync("result.json", JSON.stringify({ loadMs, firstMs, profilesMs, allMs, verified: rows.length }));
