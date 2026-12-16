const { dirname, join } = require("node:path");
const { version, optionalDependencies } = require("./package.json");

const name = `openwatch-media-${process.platform}-${process.arch}`;
const worker = process.platform === "win32" ? "openwatch-gst-vp9.exe" : "openwatch-gst-vp9";
if (optionalDependencies[name] !== version) {
  throw new Error(`Unsupported OpenWatch Media platform: ${process.platform}-${process.arch}`);
}

let file;
try {
  file = require.resolve(`${name}/package.json`);
} catch (cause) {
  throw new Error(
    `Missing ${name}@${version}. Reinstall openwatch-media with npm --include=optional. Linux requires glibc 2.36+.`,
    { cause },
  );
}
const runtime = require(file);
if (runtime.name !== name || runtime.version !== version) {
  throw new Error(`Expected ${name}@${version}. Reinstall openwatch-media with npm --include=optional.`);
}
exports.executable = join(dirname(file), "bin", worker);
