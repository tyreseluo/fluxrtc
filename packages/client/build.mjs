import { execFileSync } from "node:child_process";
import { rmSync, writeFileSync } from "node:fs";
rmSync("dist", { recursive: true, force: true });
for (const args of [[], ["--module", "commonjs", "--outDir", "dist/cjs"]])
  execFileSync(process.execPath, ["node_modules/typescript/bin/tsc", ...args], {
    stdio: "inherit",
  });
writeFileSync("dist/cjs/package.json", '{"type":"commonjs"}');
