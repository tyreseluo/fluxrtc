// Exercise only the public tarball, including the conditional type entry points.
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
process.chdir(fileURLToPath(new URL("..", import.meta.url)));
const dir = mkdtempSync(join(tmpdir(), "hvox-consumer-"));
const run = (bin, args) =>
  execFileSync(bin, args, { cwd: dir, stdio: "inherit" });
try {
  const [pkg] = JSON.parse(
    execFileSync("npm", [
      "pack",
      "--ignore-scripts",
      "--json",
      "--pack-destination",
      dir,
    ]),
  );
  if (pkg.files.some((f) => f.path.includes("node_modules")))
    throw Error("dependency bundled");
  writeFileSync(join(dir, "package.json"), '{"private":true}');
  run("npm", [
    "install",
    "--offline",
    "--ignore-scripts",
    "--no-audit",
    "--no-fund",
    "./" + pkg.filename,
  ]);
  const entries = ["", "/transport", "/admin", "/worklet"];
  const names = [
    "HvoxClient",
    "BrowserRtcTransport",
    "HvoxAdminClient",
    "createWorkletURL",
  ];
  for (const ext of ["mts", "cts"]) {
    const body = entries
      .map(
        (e, i) =>
          "import { " +
          names[i] +
          ' } from "@hvox/client' +
          e +
          '";if(typeof ' +
          names[i] +
          ' !== "function")throw Error("missing export")',
      )
      .join("\n");
    writeFileSync(join(dir, "consumer." + ext), body);
    run(process.execPath, [
      resolve("node_modules/typescript/bin/tsc"),
      "--target",
      "es2022",
      "--module",
      "nodenext",
      "--strict",
      "consumer." + ext,
    ]);
    run(process.execPath, ["consumer." + ext.replace("t", "j")]);
  }
  console.log(
    "external consumer passed ESM/CJS and types for all 4 entries, bytes:",
    pkg.size,
  );
} finally {
  rmSync(dir, { recursive: true, force: true });
}
