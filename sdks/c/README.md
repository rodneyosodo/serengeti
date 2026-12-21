# Serengeti C / C++ SDK

Use the Serengeti MQTT 3.1.1 / 5.0 broker directly from C or C++ through a small stable C ABI. The broker runs on its own runtime thread in your process and listens on a local TCP port, with no separate server process.

## Requirements

- A C11 or C++ compiler
- The native Serengeti library built once:

```bash
cargo build --release -p serengeti-ffi
# Linux:   target/release/libserengeti.so
# macOS:   target/release/libserengeti.dylib
# Windows: target/release/serengeti.dll
# plus a static archive: target/release/libserengeti.a
```

Public interface: [`include/serengeti.h`](./include/serengeti.h). The header uses `extern "C"` so it can be included directly from C++.

## Install

### From a GitHub release archive

Each platform release archive contains an installable C SDK prefix:

```text
include/serengeti.h
lib/libserengeti.so / libserengeti.dylib / libserengeti.a
lib/pkgconfig/serengeti.pc
lib/cmake/serengeti/serengetiConfig.cmake
lib/cmake/serengeti/serengetiConfigVersion.cmake
C-SDK.md
```

Extract the archive and use it with `pkg-config`:

```bash
tar -xzf serengeti-<version>-x86_64-unknown-linux-gnu.tar.gz
cd serengeti-<version>-x86_64-unknown-linux-gnu
export PKG_CONFIG_PATH="$PWD/lib/pkgconfig"
cc my_app.c $(pkg-config --cflags --libs serengeti) \
  -Wl,-rpath,"$PWD/lib" -o my_app
```

Or with CMake:

```cmake
find_package(serengeti CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE serengeti::serengeti)
```

Configure with `cmake -DCMAKE_PREFIX_PATH=/path/to/extracted/serengeti-prefix ..`.

On macOS the dylib has an `@rpath/libserengeti.dylib` install name. Link consumers
with an rpath to the extracted or installed `lib` directory (for example
`-Wl,-rpath,"$PWD/lib"`); the CMake target adds that rpath automatically on Unix.

### From source

```bash
make -C sdks/c install PREFIX=/usr/local
```

This builds `serengeti-ffi`, installs the header, shared/static library,
pkg-config file and CMake package config under `PREFIX` (`DESTDIR` is
supported for staging). After installing into a system prefix:

```bash
cc my_app.c $(pkg-config --cflags --libs serengeti) -o my_app
```

`make -C sdks/c uninstall PREFIX=/usr/local` removes the installed files.

### With Conan 2

A Conan 2 recipe is provided at `sdks/c/conanfile.py`. It downloads the
matching GitHub source tag (`v<version>.tar.gz`), builds `serengeti-ffi` with
Cargo (Rust 1.100+ must be installed in the build environment) and packages the
header and shared or static library:

```bash
conan create sdks/c --build=missing
# static variant:
conan create sdks/c -o "serengeti/*:shared=False" --build=missing

# Build the recipe from a local checkout before tagging a release:
SERENGETI_SOURCE_DIR="$PWD" conan create sdks/c --build=missing
```

Consume it from a Conan project (`conanfile.txt`):

```ini
[requires]
serengeti/0.7.1

[generators]
CMakeDeps
CMakeToolchain
```

```cmake
find_package(serengeti CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE serengeti::serengeti)
```

The recipe builds for the host architecture; cross-building is rejected. To
share binaries with your team, upload the package to your Conan remote with
`conan upload "serengeti/*" --remote=<your-remote> -c`.

## Compile and link

```bash
cc -Isdks/c/include my_app.c \
  -Ltarget/release -lserengeti -Wl,-rpath,"$PWD/target/release" \
  -o my_app
```

You can install the C SDK from source with `make -C sdks/c install PREFIX=/usr/local`
(which also installs pkg-config and CMake package files). For release archives and
package-manager usage, see [`sdks/c/README.md`](https://github.com/rodneyosodo/serengeti/blob/main/sdks/c/README.md).

For static linking, link `target/release/libserengeti.a` (plus any platform libraries required by Rust, such as `-lpthread -ldl -lm` on Linux).

## Quickstart

```c
#include "serengeti.h"
#include <stdio.h>

int main(void) {
    char *error = NULL;
    SerengetiBroker *broker = serengeti_broker_start(
        "{\"host\":\"127.0.0.1\",\"port\":0}", &error);
    if (!broker) {
        fprintf(stderr, "start failed: %s\n", error ? error : "unknown");
        serengeti_string_free(error);
        return 1;
    }

    printf("MQTT broker listening on %s:%u\n",
           serengeti_broker_host(broker), serengeti_broker_port(broker));

    /* Connect any MQTT 3.1.1/5.0 client to that host and port. */

    if (serengeti_broker_stop(broker) != 0) {
        fprintf(stderr, "stop failed: %s\n",
                serengeti_broker_last_error(broker));
    }
    serengeti_broker_free(broker);
    return 0;
}
```

## Configuration JSON

`serengeti_broker_start(config_json, &error)` accepts a JSON object; pass `NULL` or `""` for defaults (`127.0.0.1`, port `0`, memory storage, no auth). All keys are optional, snake_case:

| Key                        | Default       | Description                                           |
| -------------------------- | ------------- | ----------------------------------------------------- |
| `host`                     | `"127.0.0.1"` | Bind address (`"0.0.0.0"` to expose on the network)   |
| `port`                     | `0`           | TCP port; `0` = OS-assigned free port                 |
| `auth_file`                | none          | Auth JSON file path (username/password + ACLs)        |
| `storage_path`             | memory        | Redb file path for persistent retained messages       |
| `buffer_size`              | `524288`      | Socket send/receive buffer size                       |
| `socket_backlog`           | `1024`        | TCP listen backlog                                    |
| `max_read_buffer_size`     | `10485760`    | Max client read buffer                                |
| `max_retained_buffer_size` | `1048576`     | Maximum cumulative encoded retained-delivery buffer size              |
| `max_packet_errors`        | `100`         | Packet errors before disconnect                       |
| `message_send_timeout`     | `5`           | QoS 1/2 send timeout in seconds                       |
| `worker_threads`           | `0`           | Tokio worker threads; 0 = half available CPUs (min 1) |

Unknown keys or invalid values return `NULL` and set `error`; release the message with `serengeti_string_free(error)`.

## API

```c
SerengetiBroker *serengeti_broker_start(const char *config_json, char **error_out);
uint16_t serengeti_broker_port(const SerengetiBroker *broker);
const char *serengeti_broker_host(const SerengetiBroker *broker);
const char *serengeti_broker_last_error(const SerengetiBroker *broker);
int serengeti_broker_stop(SerengetiBroker *broker);
void serengeti_broker_free(SerengetiBroker *broker);
void serengeti_string_free(char *string);
const char *serengeti_version(void);
```

- `serengeti_broker_start` returns `NULL` on failure; `error_out` receives a heap string when non-NULL.
- `serengeti_broker_stop` gracefully stops the broker and returns `0` or `-1` (the handle remains valid and must still be freed).
- `serengeti_broker_free` stops if still running and releases the handle; `NULL` is a no-op.
- `serengeti_broker_host` and `serengeti_broker_last_error` return pointers owned by the handle and valid until `serengeti_broker_free`.
- Functions are safe across independent handles; do not race `stop`/`free` on the same handle.

## Example

`make -C sdks/c test` builds the library and runs both the minimal example and an
end-to-end MQTT 3.1.1 QoS 1 pub/sub test against the embedded broker. To compile
just the example directly:

```bash
cc -std=c11 -Wall -Wextra -Werror -Isdks/c/include sdks/c/example.c \
  -Ltarget/release -lserengeti -Wl,-rpath,"$PWD/target/release" \
  -o /tmp/serengeti-c-example
/tmp/serengeti-c-example
```

## Wasm alternative

For sandboxed or portable hosts, the same broker also ships as a Wasm component for Wasmtime-compatible runtimes with WASI sockets; see [`../wasm/README.md`](../wasm/README.md).

See [`../README.md`](../README.md) for the language SDK overview and embedding benchmarks.
