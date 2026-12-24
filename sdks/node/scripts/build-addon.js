#!/usr/bin/env node

// Compile the Node-API shim without node-gyp. Looks for the Node headers
// installed with the runtime (or NODE_INCLUDE_DIR if set).
const { execFileSync } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");

const root = path.resolve(__dirname, "..");
const source = path.join(root, "native", "serengeti_addon.c");
const outputDir = path.join(root, "build", "Release");
const output = path.join(outputDir, "serengeti.node");

function findHeaders() {
  const candidates = [
    process.env.NODE_INCLUDE_DIR,
    "/usr/include/node",
    "/usr/local/include/node",
    "/opt/homebrew/include/node",
    path.resolve(process.execPath, "..", "..", "include", "node"),
    path.resolve(path.dirname(process.execPath), "..", "include", "node"),
  ].filter(Boolean);
  for (const dir of candidates) {
    if (fs.existsSync(path.join(dir, "node_api.h"))) {
      return dir;
    }
  }
  throw new Error(
    "Node headers (node_api.h) not found. Set NODE_INCLUDE_DIR to the directory " +
      "containing node_api.h (for example /usr/include/node).",
  );
}

function findCompiler() {
  const candidates = [process.env.CC, "cc", "gcc", "clang"].filter(Boolean);
  for (const compiler of candidates) {
    try {
      execFileSync(compiler, ["--version"], { stdio: "ignore" });
      return compiler;
    } catch {
      // try next
    }
  }
  throw new Error("No C compiler found (set CC to cc, gcc, or clang).");
}

if (process.platform === "win32") {
  const message =
    "Building the Node addon on Windows is not supported by this script; " +
    "use Linux, macOS, or WSL, or compile native/serengeti_addon.c with a " +
    "POSIX-compatible toolchain.";
  if (process.env.npm_lifecycle_event === "install") {
    console.warn(`warning: ${message} Skipping addon build during install.`);
    process.exit(0);
  }
  throw new Error(message);
}

const includeDir = findHeaders();
const compiler = findCompiler();
fs.mkdirSync(outputDir, { recursive: true });
const args = [
  "-shared",
  "-fPIC",
  "-O2",
  "-std=c11",
  "-Wall",
  "-Wextra",
  `-I${includeDir}`,
  source,
  "-o",
  output,
];
if (process.platform === "linux") {
  args.push("-ldl");
} else if (process.platform === "darwin") {
  args.push("-undefined", "dynamic_lookup");
}
if (process.platform !== "win32") {
  args.push("-pthread");
}
execFileSync(compiler, args, { stdio: "inherit" });
console.log(`built ${path.relative(process.cwd(), output)}`);
