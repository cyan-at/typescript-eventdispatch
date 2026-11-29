// The library must use web-standard APIs only, so it runs in browsers
// as well as Node, Deno and Bun. tsconfig.json already compiles src/
// without Node's types; this also checks the built output.
import { readdirSync, readFileSync } from "node:fs";

const NODE_ONLY = /\bnode:|\bprocess\.|\brequire\(|\bBuffer\b|__dirname|__filename/;
let bad = 0;
for (const f of readdirSync("dist").filter((f) => f.endsWith(".js"))) {
  readFileSync(`dist/${f}`, "utf8").split("\n").forEach((line, i) => {
    if (NODE_ONLY.test(line) && !line.trimStart().startsWith("//") && !line.trimStart().startsWith("*")) {
      console.error(`dist/${f}:${i + 1}: Node-only API: ${line.trim()}`);
      bad++;
    }
  });
}
if (bad) process.exit(1);
console.log("dist: web-standard APIs only");
