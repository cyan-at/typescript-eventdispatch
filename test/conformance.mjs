// Runs the eventdispatch-spec conformance scenarios (spec/ submodule)
// against dist/. Profiles: queue, cs, sim, recording.
//
//   node test/conformance.mjs [--spec DIR] [--stress N] [--seed S] [--maxdelay MS] [--only PREFIX] [-v]
//   deno run -A test/conformance.mjs ...
//   bun test/conformance.mjs ...
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { runScenarios } from "./runner.mjs";

const argv = globalThis.Deno ? Deno.args : process.argv.slice(2);
const exit = (code) => (globalThis.Deno ? Deno.exit(code) : process.exit(code));
function opt(name, dflt) {
  const i = argv.indexOf(`--${name}`);
  return i >= 0 ? argv[i + 1] : dflt;
}
const SPEC = opt("spec", "spec");
const stress = Number(opt("stress", "0"));
const seed = opt("seed", "1");

/** Every scenario under the spec checkout. */
export function loadScenarios(spec = SPEC) {
  const walk = (dir) => readdirSync(dir).flatMap((name) => {
    const p = join(dir, name);
    if (statSync(p).isDirectory()) return walk(p);
    return name.endsWith(".json") ? [JSON.parse(readFileSync(p, "utf8"))] : [];
  });
  return walk(join(spec, "conformance", "scenarios"));
}

let scenarios;
try { scenarios = loadScenarios(); } catch {
  console.error(`no spec at ${SPEC} (git submodule update --init)`);
  exit(2);
}
const verbose = argv.includes("-v");
const r = await runScenarios(scenarios, {
  stress, seed, maxDelay: Number(opt("maxdelay", "5")), only: opt("only", ""),
  log: (line) => { if (verbose || !line.startsWith("ok")) console.log(line); },
});
const runtime = globalThis.Deno ? `deno ${Deno.version.deno}` : globalThis.Bun ? `bun ${Bun.version}` : `node ${process.version}`;
console.log(`\n${runtime}: ${r.passed} passed, ${r.failures.length} failed, ${r.expected} expected failures, ${r.skipped} skipped (profile not claimed)`
  + (stress > 0 ? `; stress ${stress} reps, seed ${seed}` : ""));
for (const f of r.failures) console.log(`\n${f}`);
exit(r.failures.length > 0 ? 1 : 0);
