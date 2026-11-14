// Builds the engine into a single executable, with nothing else to install.
//
//   npm --prefix engine run build:binary [-- --node <path> --output <path>]
//
// `--node` names the Node binary to build from, which sets the platform: a release
// builds each platform from that platform's official Node. It defaults to the Node
// running this. Needs Node 26, for `--build-sea`.

import { execFileSync } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { build } from "esbuild";

const root = resolve(import.meta.dirname, "../..");
const { values } = parseArgs({
  options: {
    node: { type: "string", default: process.execPath },
    output: { type: "string", default: join(root, "dist", "coflux-engine") },
  },
});

const version = readFileSync(join(root, "..", "VERSION"), "utf8").trim();
const work = join(root, "dist", "build");
mkdirSync(work, { recursive: true });
const bundle = join(work, "engine.mjs");

await build({
  entryPoints: [join(root, "node", "src", "main.ts")],
  outfile: bundle,
  bundle: true,
  platform: "node",
  format: "esm",
  target: "node26",
  define: { COFLUX_VERSION: JSON.stringify(version) },
  // `ws` uses these if they're installed, and does without if not.
  external: ["bufferutil", "utf-8-validate"],
  // Dependencies written as CommonJS call `require`, which an ES module doesn't
  // have. Inside the executable there are no files, so it's only for built-ins.
  banner: {
    js: 'import { createRequire } from "node:module"; const require = createRequire(process.execPath);',
  },
  legalComments: "none",
  logLevel: "warning",
});

const config = join(work, "sea.json");
mkdirSync(dirname(values.output), { recursive: true });
writeFileSync(
  config,
  JSON.stringify({
    main: bundle,
    mainFormat: "module",
    executable: values.node,
    output: values.output,
    disableExperimentalSEAWarning: true,
  }),
);
execFileSync(process.execPath, ["--build-sea", config], { stdio: "inherit" });
console.log(`Built ${values.output} (${version})`);
