const fs = require("node:fs");
const path = require("node:path");

let addon = null;

function loadAddon() {
  if (addon) {
    return addon;
  }
  const candidates = [
    path.join(__dirname, "build", "Release", "serengeti.node"),
    path.join(__dirname, "build", "Debug", "serengeti.node"),
    path.join(__dirname, "build", "serengeti.node"),
  ];
  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) {
      addon = require(candidate);
      return addon;
    }
  }
  throw new Error(
    "Serengeti Node addon is not built. On Linux or macOS, run " +
      "`node node_modules/serengeti-mqtt/scripts/build-addon.js` " +
      "(or `npm run build` inside the package). On Windows, build the addon " +
      "under WSL or with a POSIX-compatible toolchain.",
  );
}

function libraryFilename() {
  if (process.platform === "darwin") return "libserengeti.dylib";
  if (process.platform === "win32") return "serengeti.dll";
  return "libserengeti.so";
}

function libraryCandidates() {
  const name = libraryFilename();
  const candidates = [];
  if (process.env.SERENGETI_LIBRARY) {
    const candidate = path.resolve(process.env.SERENGETI_LIBRARY);
    try {
      if (fs.statSync(candidate).isDirectory()) {
        candidates.push(path.join(candidate, name));
      } else {
        candidates.push(candidate);
      }
    } catch {
      candidates.push(candidate);
    }
  }
  const repoRoot = path.resolve(__dirname, "..", "..");
  for (const root of [process.cwd(), repoRoot]) {
    candidates.push(path.join(root, "target", "release", name));
    candidates.push(path.join(root, "target", "debug", name));
  }
  candidates.push(path.join(__dirname, name));
  candidates.push(path.join(__dirname, "lib", name));
  return candidates;
}

function discoverLibrary() {
  const candidates = libraryCandidates();
  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) {
      return candidate;
    }
  }
  return null;
}

function findLibrary() {
  const found = discoverLibrary();
  if (found) {
    return found;
  }
  const candidates = libraryCandidates();
  throw new Error(
    "Could not find libserengeti. Build it with " +
      "`cargo build --release -p serengeti-ffi` and set SERENGETI_LIBRARY " +
      "to the shared library. Tried:\n  " +
      candidates.join("\n  "),
  );
}

const CAMEL_TO_CONFIG = {
  authFile: "auth_file",
  storagePath: "storage_path",
  bufferSize: "buffer_size",
  socketBacklog: "socket_backlog",
  maxReadBufferSize: "max_read_buffer_size",
  maxRetainedBufferSize: "max_retained_buffer_size",
  maxPacketErrors: "max_packet_errors",
  messageSendTimeout: "message_send_timeout",
  workerThreads: "worker_threads",
};

const CONFIG_FIELDS = new Set([
  "host",
  "port",
  ...Object.keys(CAMEL_TO_CONFIG),
  ...Object.values(CAMEL_TO_CONFIG),
]);

function normalizeOptions(options) {
  const payload = { host: "127.0.0.1", port: 0 };
  for (const [key, value] of Object.entries(options || {})) {
    if (value === undefined) continue;
    if (!CONFIG_FIELDS.has(key)) {
      throw new TypeError(`unknown SerengetiBroker option: ${key}`);
    }
    const mapped = CAMEL_TO_CONFIG[key] || key;
    payload[mapped] = value;
  }
  return payload;
}

function formatAddress(host, port) {
  if (host.includes(":") && !host.startsWith("[")) {
    return `[${host}]:${port}`;
  }
  return `${host}:${port}`;
}

class SerengetiBroker {
  constructor(options = {}) {
    const native = loadAddon();
    const payload = normalizeOptions(options);
    const libraryPath = discoverLibrary();
    const started = native.start(JSON.stringify(payload), libraryPath);
    this._native = native;
    this._handle = started.handle;
    this._host = started.host;
    this._port = started.port;
    this._version = started.version;
    this._running = true;
  }

  static start(options = {}) {
    return new SerengetiBroker(options);
  }

  get host() {
    return this._host;
  }

  get port() {
    return this._port;
  }

  get address() {
    return formatAddress(this._host, this._port);
  }

  get running() {
    return this._running;
  }

  get version() {
    return this._version;
  }

  stop() {
    if (!this._handle || !this._running) {
      return;
    }
    this._native.stop(this._handle);
    this._running = false;
  }

  close() {
    if (!this._handle) {
      return;
    }
    const handle = this._handle;
    this._handle = null;
    try {
      if (this._running) {
        this._native.stop(handle);
      }
    } finally {
      this._running = false;
      this._native.destroy(handle);
    }
  }

  toString() {
    return this._handle
      ? `SerengetiBroker(${this.address})`
      : "SerengetiBroker(closed)";
  }
}

if (typeof Symbol.dispose === "symbol") {
  SerengetiBroker.prototype[Symbol.dispose] = function dispose() {
    this.close();
  };
}

function libraryVersion() {
  return loadAddon().version(discoverLibrary());
}

module.exports = {
  SerengetiBroker,
  findLibrary,
  libraryVersion,
};
