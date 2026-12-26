# Serengeti Java SDK

Embed the Serengeti MQTT 3.1.1 / 5.0 broker inside a Java process using the Foreign Function & Memory API (no JNI shim or external dependencies). The broker runs on its own runtime thread inside the JVM process and listens on a local TCP port.

## Requirements

- JDK 22+ (developed and tested with JDK 27)
- The native Serengeti library built once:

```bash
cargo build --release -p serengeti-ffi
# Linux:   target/release/libserengeti.so
# macOS:   target/release/libserengeti.dylib
# Windows: target/release/serengeti.dll
```

The SDK finds `libserengeti` through `SERENGETI_LIBRARY` (file or directory), the `serengeti.library` system property, or `target/release` / `target/debug` next to the current directory or its parents. It does not search system library directories; set `SERENGETI_LIBRARY` (or `-Dserengeti.library`) to an explicit library path when installing it elsewhere.

## Install

Releases are published to Maven Central as `io.github.rodneyosodo:serengeti`:

```xml
<dependency>
  <groupId>io.github.rodneyosodo</groupId>
  <artifactId>serengeti</artifactId>
  <version>0.7.8</version>
</dependency>
```

Or with Gradle:

```groovy
implementation("io.github.rodneyosodo:serengeti:0.7.8")
```

The artifact has no external dependencies beyond the JDK and does not bundle the native `libserengeti` library. On newer JDKs, run with:

```bash
java --enable-native-access=ALL-UNNAMED -cp ... your.Main
```

Alternatively, copy/compile the single source file [`src/main/java/io/serengeti/SerengetiBroker.java`](./src/main/java/io/serengeti/SerengetiBroker.java) into your project:

```bash
javac -d out src/main/java/io/serengeti/SerengetiBroker.java
```

## Quickstart

```java
import io.serengeti.SerengetiBroker;

public class Main {
    public static void main(String[] args) throws Exception {
        try (SerengetiBroker broker = SerengetiBroker.start()) {
            System.out.println("MQTT broker on " + broker.address()); // 127.0.0.1:<port>

            // Connect Eclipse Paho or any MQTT 3.1.1/5.0 client to
            // broker.host() and broker.port().
        }
    }
}
```

With options via the builder:

```java
SerengetiBroker broker = SerengetiBroker.builder()
    .host("127.0.0.1")          // "0.0.0.0" to expose on the network
    .port(0)                    // 0 = OS-assigned free port
    .authFile("./auth.json")    // optional auth + ACL file
    .storagePath("./retained.redb")
    .workerThreads(2)
    .start();
try {
    // ...
} finally {
    broker.close();
}
```

### API

| Member                                | Description                                                                                                                                                                                                          |
| ------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SerengetiBroker.start()`             | Start with defaults (`127.0.0.1`, port `0`)                                                                                                                                                                          |
| `SerengetiBroker.start(host, port)`   | Start on a host/port                                                                                                                                                                                                 |
| `SerengetiBroker.startWithJson(json)` | Start from raw JSON config                                                                                                                                                                                           |
| `SerengetiBroker.builder()`           | Fluent options builder (`host`, `port`, `authFile`, `storagePath`, `bufferSize`, `socketBacklog`, `maxReadBufferSize`, `maxRetainedBufferSize`, `maxPacketErrors`, `messageSendTimeout`, `workerThreads`, `start()`) |
| `broker.host()`                       | Configured bind host                                                                                                                                                                                                 |
| `broker.port()`                       | Actual bound TCP port                                                                                                                                                                                                |
| `broker.address()`                    | `host:port` string                                                                                                                                                                                                   |
| `broker.running()`                    | Whether the broker is running                                                                                                                                                                                        |
| `broker.stop()`                       | Gracefully stop (instance can still be closed)                                                                                                                                                                       |
| `broker.close()`                      | Stop and free the native handle (`AutoCloseable`)                                                                                                                                                                    |
| `SerengetiBroker.findLibrary()`       | Resolved native library path                                                                                                                                                                                         |
| `SerengetiBroker.libraryVersion()`    | Version string from the native library                                                                                                                                                                               |

## Example and tests

```bash
# Example
javac -d /tmp/serengeti-java-example \
  sdks/java/src/main/java/io/serengeti/SerengetiBroker.java \
  sdks/java/examples/PubSubExample.java
SERENGETI_LIBRARY="$PWD/target/release/libserengeti.so" \
  java --enable-native-access=ALL-UNNAMED \
  -cp /tmp/serengeti-java-example PubSubExample

# Tests
javac -d /tmp/serengeti-java-test \
  sdks/java/src/main/java/io/serengeti/SerengetiBroker.java \
  sdks/java/test/io/serengeti/MiniMqttClient.java \
  sdks/java/test/io/serengeti/EmbeddedBrokerTest.java
SERENGETI_LIBRARY="$PWD/target/release/libserengeti.so" \
  java --enable-native-access=ALL-UNNAMED \
  -cp /tmp/serengeti-java-test io.serengeti.EmbeddedBrokerTest
```

## Wasm alternative

For sandboxed or portable hosts, the same broker also ships as a Wasm component for Wasmtime-compatible runtimes with WASI sockets; see the [Wasm SDK README](https://github.com/rodneyosodo/serengeti/blob/main/sdks/wasm/README.md).

See the [SDK overview](https://github.com/rodneyosodo/serengeti/blob/main/sdks/README.md) for shared options, the C ABI, and embedding benchmarks for the other languages.
