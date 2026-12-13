import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync,
} from "node:fs";
import { cpus, homedir, release } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../../", import.meta.url));
const build = join(root, "target/us-core");
const key = "hl7.fhir.us.core#7.0.0";
const source = resolve(process.argv[2] || join(homedir(), ".fhir/packages", key, "package"));
const compare = process.env.COMPARE_BASELINE === "1";
const baseline = readFileSync(new URL("baseline.sha", import.meta.url), "utf8").trim();
assert.match(baseline, /^[0-9a-f]{40}$/);
const baselineWorker = join(build, "baseline-" + baseline);
if (compare && !existsSync(baselineWorker)) {
  throw new Error("Build the reference worker first with sh benches/us-core/baseline.sh");
}
const modes = compare
  ? ["rust", "js", "rustBefore", "jsFit", "rustFit", "jsClone", "rustFitBefore"]
  : ["rust", "js", "rustFit", "jsFit", "jsClone"];
const rounds = Number(process.env.ROUNDS ?? 2 * modes.length);
const passes = Number(process.env.PASSES ?? 3);
for (const n of [rounds, passes]) assert(Number.isSafeInteger(n) && n > 0);
const metrics = ["loadMs", "firstMs", "profilesMs", "allMs"];
const sha256 = bytes => createHash("sha256").update(bytes).digest("hex");
const read = file => JSON.parse(readFileSync(file, "utf8"));
const cmd = (bin, ...args) => execFileSync(bin, args, { cwd: root, encoding: "utf8" }).trim();

// Copy only the top-level indexed resources, the index and package manifest.
// Both readers see exactly the same files, without access to cached dependencies.
function fixture(cache) {
  const target = join(cache, key, "package");
  mkdirSync(target, { recursive: true });
  const hash = createHash("sha256");
  const rows = [];
  const resources = new Set();
  for (const file of readdirSync(source).filter(f => f.endsWith(".json")).sort()) {
    const bytes = readFileSync(join(source, file));
    const record = JSON.parse(bytes);
    hash.update(file).update("\0").update(bytes).update("\0");
    writeFileSync(join(target, file), bytes);
    if (file !== "package.json" && file !== ".index.json") {
      assert.equal(typeof record.url, "string", file);
      rows.push([record.url, record.resourceType, file]);
      resources.add(sha256(bytes));
    }
  }
  const manifest = read(join(target, "package.json"));
  assert.equal(manifest.name + "#" + manifest.version, key);
  const index = read(join(target, ".index.json"));
  assert.deepEqual(index.files.map(f => f.filename).sort(), rows.map(r => r[2]));
  assert.equal(rows.length, 211);
  assert.equal(resources.size, 211);
  assert.equal(new Set(rows.map(r => r[0])).size, 211);
  assert.equal(rows.filter(r => r[1] === "StructureDefinition").length, 63);
  const digest = hash.digest("hex");
  assert.equal(digest, "f2da8d524d1c6ab7ce78d9b360b2af990c3143aa7b8b7dfa45a92f5f2f88291e",
    "Unexpected US Core 7.0.0 content. Use the unmodified package from the registry.");
  writeFileSync(join(cache, "queries.json"), JSON.stringify(rows));
  return { digest, resources };
}

// Check the committed blobs after the Rust process exits, outside every timer.
// A correct lookup alone could still be reading the extracted source files.
function verifyBlobs(cwd, expected) {
  const root = join(cwd, "cache/store/blobs");
  const missing = new Set(expected);
  for (const entry of readdirSync(root, { recursive: true, withFileTypes: true })) {
    if (entry.isFile()) missing.delete(sha256(readFileSync(join(entry.parentPath, entry.name))));
  }
  assert.equal(missing.size, 0, "missing or modified resource in the content store");
  return expected.size;
}

function sample(mode, cache, resources) {
  const cwd = mkdtempSync(join(cache, "sample-"));
  try {
    const args = [cache, String(passes)];
    const before = mode.endsWith("Before");
    const rust = mode.startsWith("rust");
    const rustWorker = before ? baselineWorker : join(build, "target/release/us-core-worker");
    const worker = rust ? rustWorker : process.execPath;
    if (!rust) args.unshift(join(build, "worker.mjs"));
    execFileSync(worker, [...args, mode.replace(/Before$/, "")], {
      cwd, stdio: "inherit", timeout: 120_000,
      env: { ...process.env, HOME: cwd, TMPDIR: cwd },
    });
    const result = read(join(cwd, "result.json"));
    assert.equal(result.verified, 211);
    if (rust) result.verifiedBlobs = verifyBlobs(cwd, resources);
    for (const k of metrics) assert(Number.isFinite(result[k]) && result[k] > 0);
    return result;
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
}

function median(values) {
  values.sort((a, b) => a - b);
  const half = Math.floor(values.length / 2);
  return (values[half] + values[values.length - 1 - half]) / 2;
}

// Include uncommitted sources in the fingerprint so local trials are identifiable.
function sourceHash() {
  const files = ["Cargo.toml", "Cargo.lock", "core/Cargo.toml"];
  for (const dir of ["src", "core/src"]) {
    for (const file of readdirSync(join(root, dir), { recursive: true })) {
      if (file.endsWith(".rs")) files.push(dir + "/" + file);
    }
  }
  const hash = createHash("sha256");
  for (const file of files.sort()) {
    hash.update(file).update("\0").update(readFileSync(join(root, file))).update("\0");
  }
  return hash.digest("hex");
}

const cache = mkdtempSync(join(build, "fixture-"));
try {
  const { digest, resources } = fixture(cache);
  const env = {
    sha: cmd("git", "rev-parse", "HEAD"), sourceSha256: sourceHash(),
    baselineSha: compare ? baseline : undefined,
    dirtyLibrary: Boolean(cmd("git", "status", "--porcelain", "--", "core", "src", "Cargo.*")),
    cpu: cpus()[0]?.model, platform: [process.platform, release(), process.arch],
    node: process.version, rust: cmd("rustc", "-V"),
    loader: read(join(build, "node_modules/fhir-package-loader/package.json")).version,
    package: key, fixtureSha256: digest, rounds, passes,
  };
  console.log(env);
  const samples = [];
  // Discard the first round. Rotate the first worker to balance order effects.
  for (let round = 0; round <= rounds; round++) {
    const record = {};
    for (let i = 0; i < modes.length; i++) {
      const mode = modes[(round + i) % modes.length];
      record[mode] = sample(mode, cache, resources);
    }
    if (round > 0) samples.push(record);
    console.log("round", round, JSON.stringify(record));
  }
  const medians = Object.fromEntries(modes.map(mode => [
    mode, Object.fromEntries(metrics.map(k => [k, median(samples.map(s => s[mode][k]))])),
  ]));
  console.table(medians);
  writeFileSync(join(build, "results.json"), JSON.stringify({ env, samples, medians }, null, 2));
} finally {
  rmSync(cache, { recursive: true, force: true });
}
