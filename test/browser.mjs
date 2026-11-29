// Runs the unit tests and the conformance scenarios in a real browser
// (installed Google Chrome, through Playwright), against dist/.
//
//   node test/browser.mjs [--stress N] [--seed S]
import { createServer } from "node:http";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { extname, join, normalize } from "node:path";
import { chromium } from "playwright";

const argv = process.argv.slice(2);
const opt = (n, d) => (argv.includes(`--${n}`) ? argv[argv.indexOf(`--${n}`) + 1] : d);
const stress = Number(opt("stress", "0"));
const seed = opt("seed", "1");

const walk = (dir) => readdirSync(dir).flatMap((name) => {
  const p = join(dir, name);
  if (statSync(p).isDirectory()) return walk(p);
  return name.endsWith(".json") ? [JSON.parse(readFileSync(p, "utf8"))] : [];
});
const scenarios = walk(join("spec", "conformance", "scenarios"));

const types = { ".html": "text/html", ".js": "text/javascript", ".mjs": "text/javascript", ".map": "application/json" };
const server = createServer((req, res) => {
  const path = normalize(decodeURIComponent(new URL(req.url, "http://x").pathname)).replace(/^\/+/, "");
  if (!/^(dist|test)\//.test(path)) { res.writeHead(404).end(); return; }
  try {
    const body = readFileSync(path);
    res.writeHead(200, { "content-type": types[extname(path)] ?? "application/octet-stream" }).end(body);
  } catch { res.writeHead(404).end(); }
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));
const url = `http://127.0.0.1:${server.address().port}/test/browser.html`;

const browser = await chromium.launch({ channel: "chrome" });
let failed = 0;
try {
  const page = await browser.newPage();
  page.on("pageerror", (e) => { console.log(`page error: ${e}`); failed++; });
  await page.goto(url);
  await page.waitForFunction(() => window.__edReady === true);
  const version = await browser.version();

  const unit = await page.evaluate(async () => {
    const lines = [];
    const r = await window.__ed.runUnitTests("", (l) => lines.push(l));
    return { ...r, lines };
  });
  for (const l of unit.lines) if (!l.startsWith("ok")) console.log(l);
  console.log(`chrome ${version} unit: ${unit.ran - unit.failed} passed, ${unit.failed} failed`);
  failed += unit.failed;

  const conf = await page.evaluate(async ({ scenarios, stress, seed }) => {
    const lines = [];
    const r = await window.__ed.runScenarios(scenarios, { stress, seed, log: (l) => lines.push(l) });
    return { ...r, lines };
  }, { scenarios, stress, seed });
  console.log(`chrome ${version} conformance: ${conf.passed} passed, ${conf.failures.length} failed, `
    + `${conf.expected} expected failures, ${conf.skipped} skipped (profile not claimed)`
    + (stress > 0 ? `; stress ${stress} reps, seed ${seed}` : ""));
  for (const f of conf.failures) console.log(`\n${f}`);
  failed += conf.failures.length;
} finally {
  await browser.close();
  server.close();
}
process.exit(failed > 0 ? 1 : 0);
