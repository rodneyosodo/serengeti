package io.serengeti;

import java.lang.foreign.AddressLayout;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * An in-process Serengeti MQTT broker.
 *
 * <p>Requires Java 22+ for the Foreign Function &amp; Memory API. Build the
 * native library with {@code cargo build --release -p serengeti-ffi} and
 * either run from the repository root or set {@code SERENGETI_LIBRARY} to
 * the shared library path (or a directory containing it).
 *
 * <pre>{@code
 * try (SerengetiBroker broker = SerengetiBroker.start()) {
 *     // connect an MQTT client to broker.host() and broker.port()
 * }
 * }</pre>
 */
public final class SerengetiBroker implements AutoCloseable {

    private static final AddressLayout ADDRESS = ValueLayout.ADDRESS;
    private static final ValueLayout.OfInt C_INT = ValueLayout.JAVA_INT;
    private static final ValueLayout.OfShort C_UINT16 = ValueLayout.JAVA_SHORT;

    private MemorySegment handle;
    private final String host;
    private final int port;
    private volatile boolean running = true;

    private SerengetiBroker(String configJson) {
        Native.ensureLoaded();
        this.handle = startNative(configJson);
        this.host = Native.host(handle);
        this.port = Native.port(handle);
    }

    private static MemorySegment startNative(String configJson) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment config = arena.allocateFrom(configJson);
            MemorySegment errorOut = arena.allocate(ADDRESS);
            errorOut.set(ADDRESS, 0, MemorySegment.NULL);
            MemorySegment started;
            try {
                started = (MemorySegment) Native.START.invokeExact(
                    config,
                    errorOut
                );
            } catch (Throwable t) {
                throw new IllegalStateException(
                    "failed to call serengeti_broker_start",
                    t
                );
            }
            if (!started.equals(MemorySegment.NULL)) {
                return started;
            }
            MemorySegment errorSegment = errorOut.get(ADDRESS, 0);
            String message = "unknown error";
            if (!errorSegment.equals(MemorySegment.NULL)) {
                message = errorSegment.reinterpret(1 << 20).getString(0);
                Native.stringFree(errorSegment);
            }
            throw new IllegalStateException(
                "failed to start embedded broker: " + message
            );
        }
    }

    /** Start a broker with default settings (127.0.0.1, OS-assigned port). */
    public static SerengetiBroker start() {
        return new SerengetiBroker("{}");
    }

    /** Start a broker on the given host and port (use port 0 for an ephemeral port). */
    public static SerengetiBroker start(String host, int port) {
        return builder().host(host).port(port).start();
    }

    /** Start a broker from a raw JSON configuration string. */
    public static SerengetiBroker startWithJson(String configJson) {
        return new SerengetiBroker(configJson);
    }

    /** Builder for embedded broker options. */
    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {

        private String host = "127.0.0.1";
        private int port = 0;
        private String authFile;
        private String storagePath;
        private Integer bufferSize;
        private Integer socketBacklog;
        private Integer maxReadBufferSize;
        private Integer maxRetainedBufferSize;
        private Integer maxPacketErrors;
        private Integer messageSendTimeout;
        private Integer workerThreads;

        public Builder host(String host) {
            this.host = host;
            return this;
        }

        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder authFile(String authFile) {
            this.authFile = authFile;
            return this;
        }

        public Builder storagePath(String storagePath) {
            this.storagePath = storagePath;
            return this;
        }

        public Builder bufferSize(int value) {
            this.bufferSize = value;
            return this;
        }

        public Builder socketBacklog(int value) {
            this.socketBacklog = value;
            return this;
        }

        public Builder maxReadBufferSize(int value) {
            this.maxReadBufferSize = value;
            return this;
        }

        public Builder maxRetainedBufferSize(int value) {
            this.maxRetainedBufferSize = value;
            return this;
        }

        public Builder maxPacketErrors(int value) {
            this.maxPacketErrors = value;
            return this;
        }

        public Builder messageSendTimeout(int value) {
            this.messageSendTimeout = value;
            return this;
        }

        public Builder workerThreads(int value) {
            this.workerThreads = value;
            return this;
        }

        public SerengetiBroker start() {
            StringBuilder json = new StringBuilder("{");
            appendString(json, "host", host, true);
            appendNumber(json, "port", port);
            appendString(json, "auth_file", authFile, false);
            appendString(json, "storage_path", storagePath, false);
            appendNumber(json, "buffer_size", bufferSize);
            appendNumber(json, "socket_backlog", socketBacklog);
            appendNumber(json, "max_read_buffer_size", maxReadBufferSize);
            appendNumber(
                json,
                "max_retained_buffer_size",
                maxRetainedBufferSize
            );
            appendNumber(json, "max_packet_errors", maxPacketErrors);
            appendNumber(json, "message_send_timeout", messageSendTimeout);
            appendNumber(json, "worker_threads", workerThreads);
            if (json.charAt(json.length() - 1) == ',') {
                json.setLength(json.length() - 1);
            }
            json.append('}');
            return new SerengetiBroker(json.toString());
        }

        private static void appendString(
            StringBuilder out,
            String key,
            String value,
            boolean always
        ) {
            if (value == null && !always) return;
            out.append('"')
                .append(key)
                .append("\":\"")
                .append(escape(value == null ? "" : value))
                .append("\",");
        }

        private static void appendNumber(
            StringBuilder out,
            String key,
            Integer value
        ) {
            if (value == null) return;
            out.append('"').append(key).append("\":").append(value).append(',');
        }

        private static String escape(String value) {
            StringBuilder escaped = new StringBuilder();
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                switch (c) {
                    case '\\' -> escaped.append("\\\\");
                    case '"' -> escaped.append("\\\"");
                    case '\n' -> escaped.append("\\n");
                    case '\r' -> escaped.append("\\r");
                    case '\t' -> escaped.append("\\t");
                    default -> {
                        if (c < 0x20) {
                            escaped.append(String.format("\\u%04x", (int) c));
                        } else {
                            escaped.append(c);
                        }
                    }
                }
            }
            return escaped.toString();
        }
    }

    /** Configured bind host. */
    public String host() {
        return host;
    }

    /** Actual bound TCP port (resolved when port 0 was requested). */
    public int port() {
        return port;
    }

    /** {@code host:port} endpoint for MQTT clients. */
    public String address() {
        if (host.contains(":") && !host.startsWith("[")) {
            return "[" + host + "]:" + port;
        }
        return host + ":" + port;
    }

    public boolean running() {
        return running;
    }

    /** Gracefully stop the broker; the instance can still be closed afterwards. */
    public synchronized void stop() {
        if (!running || handle == null) {
            return;
        }
        int rc;
        try {
            rc = (int) Native.STOP.invokeExact(handle);
        } catch (Throwable t) {
            throw new IllegalStateException(
                "failed to stop embedded broker",
                t
            );
        }
        if (rc != 0) {
            String message = Native.lastError(handle);
            running = false;
            throw new IllegalStateException(
                "failed to stop embedded broker: " +
                    (message != null ? message : "unknown error")
            );
        }
        running = false;
    }

    @Override
    public synchronized void close() {
        MemorySegment current = handle;
        if (current == null) {
            return;
        }
        try {
            if (running) {
                stop();
            }
        } finally {
            running = false;
            handle = null;
            try {
                Native.FREE.invokeExact(current);
            } catch (Throwable t) {
                throw new IllegalStateException(
                    "failed to free embedded broker",
                    t
                );
            }
        }
    }

    /** Loaded native library path. */
    public static String findLibrary() {
        return LibraryLocator.find();
    }

    /** Native library version string. */
    public static String libraryVersion() {
        return Native.version();
    }

    @Override
    public String toString() {
        return running
            ? "SerengetiBroker(" + address() + ")"
            : "SerengetiBroker(closed)";
    }

    private static final class LibraryLocator {

        private static final String FILENAME = libraryFilename();

        private static String libraryFilename() {
            String os = System.getProperty("os.name", "").toLowerCase();
            if (
                os.contains("mac") || os.contains("darwin")
            ) return "libserengeti.dylib";
            if (os.contains("win")) return "serengeti.dll";
            return "libserengeti.so";
        }

        static String find() {
            List<Path> candidates = new ArrayList<>();
            String explicit = System.getProperty("serengeti.library");
            if (explicit == null || explicit.isEmpty()) {
                explicit = System.getenv("SERENGETI_LIBRARY");
            }
            if (explicit != null && !explicit.isEmpty()) {
                Path path = Path.of(explicit).toAbsolutePath();
                candidates.add(
                    Files.isDirectory(path) ? path.resolve(FILENAME) : path
                );
            }
            Path cwd = Path.of(
                System.getProperty("user.dir", ".")
            ).toAbsolutePath();
            for (Path root = cwd; root != null; root = root.getParent()) {
                candidates.add(
                    root.resolve("target").resolve("release").resolve(FILENAME)
                );
                candidates.add(
                    root.resolve("target").resolve("debug").resolve(FILENAME)
                );
            }
            for (Path candidate : candidates) {
                if (Files.isRegularFile(candidate)) {
                    return candidate.toString();
                }
            }
            throw new IllegalStateException(
                "Could not find " +
                    FILENAME +
                    ". Build it with " +
                    "`cargo build --release -p serengeti-ffi` and set SERENGETI_LIBRARY " +
                    "or -Dserengeti.library. Tried: " +
                    candidates
            );
        }
    }

    private static final class Native {

        private static final Linker LINKER = Linker.nativeLinker();
        private static final SymbolLookup LOOKUP;
        private static final MethodHandle START;
        private static final MethodHandle PORT;
        private static final MethodHandle HOST;
        private static final MethodHandle LAST_ERROR;
        private static final MethodHandle STOP;
        private static final MethodHandle FREE;
        private static final MethodHandle STRING_FREE;
        private static final MethodHandle VERSION;
        private static final boolean LOADED;

        static {
            SymbolLookup lookup = null;
            boolean loaded = false;
            try {
                Path libraryPath = Path.of(LibraryLocator.find());
                lookup = SymbolLookup.libraryLookup(
                    libraryPath,
                    Arena.global()
                );
                loaded = true;
            } catch (Throwable ignored) {
                // Surfaces as a clear error on first use via ensureLoaded().
            }
            LOOKUP = lookup;
            LOADED = loaded;
            START = lookup(
                "serengeti_broker_start",
                FunctionDescriptor.of(ADDRESS, ADDRESS, ADDRESS)
            );
            PORT = lookup(
                "serengeti_broker_port",
                FunctionDescriptor.of(C_UINT16, ADDRESS)
            );
            HOST = lookup(
                "serengeti_broker_host",
                FunctionDescriptor.of(ADDRESS, ADDRESS)
            );
            LAST_ERROR = lookup(
                "serengeti_broker_last_error",
                FunctionDescriptor.of(ADDRESS, ADDRESS)
            );
            STOP = lookup(
                "serengeti_broker_stop",
                FunctionDescriptor.of(C_INT, ADDRESS)
            );
            FREE = lookup(
                "serengeti_broker_free",
                FunctionDescriptor.ofVoid(ADDRESS)
            );
            STRING_FREE = lookup(
                "serengeti_string_free",
                FunctionDescriptor.ofVoid(ADDRESS)
            );
            VERSION = lookup(
                "serengeti_version",
                FunctionDescriptor.of(ADDRESS)
            );
        }

        private static void ensureLoaded() {
            if (!LOADED) {
                LibraryLocator.find();
            }
            if (LOOKUP == null) {
                throw new IllegalStateException(
                    "Serengeti native library is not loaded"
                );
            }
        }

        private static MethodHandle lookup(
            String name,
            FunctionDescriptor descriptor
        ) {
            if (LOOKUP == null) {
                return null;
            }
            MemorySegment symbol = LOOKUP.find(name).orElseThrow(() ->
                new IllegalStateException("Missing symbol " + name)
            );
            return LINKER.downcallHandle(symbol, descriptor);
        }

        static int port(MemorySegment handle) {
            try {
                short value = (short) PORT.invokeExact(handle);
                return Short.toUnsignedInt(value);
            } catch (Throwable t) {
                throw new IllegalStateException(
                    "serengeti_broker_port failed",
                    t
                );
            }
        }

        static String host(MemorySegment handle) {
            try {
                MemorySegment ptr = (MemorySegment) HOST.invokeExact(handle);
                if (ptr.equals(MemorySegment.NULL)) return "";
                return ptr.reinterpret(4096).getString(0);
            } catch (Throwable t) {
                throw new IllegalStateException(
                    "serengeti_broker_host failed",
                    t
                );
            }
        }

        static String lastError(MemorySegment handle) {
            try {
                MemorySegment ptr = (MemorySegment) LAST_ERROR.invokeExact(
                    handle
                );
                if (ptr.equals(MemorySegment.NULL)) return null;
                return ptr.reinterpret(1 << 20).getString(0);
            } catch (Throwable t) {
                throw new IllegalStateException(
                    "serengeti_broker_last_error failed",
                    t
                );
            }
        }

        static void stringFree(MemorySegment ptr) {
            try {
                STRING_FREE.invokeExact(ptr);
            } catch (Throwable t) {
                throw new IllegalStateException(
                    "serengeti_string_free failed",
                    t
                );
            }
        }

        static String version() {
            ensureLoaded();
            try {
                MemorySegment ptr = (MemorySegment) VERSION.invokeExact();
                if (ptr.equals(MemorySegment.NULL)) return "";
                return ptr.reinterpret(128).getString(0);
            } catch (Throwable t) {
                throw new IllegalStateException("serengeti_version failed", t);
            }
        }
    }
}
