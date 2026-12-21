#!/usr/bin/env bash
# Build the native embedding library once, then run every language SDK's
# end-to-end tests (real MQTT pub/sub over the embedded broker).
#
# Requirements: cargo/rustc, cc, python3 + paho-mqtt, node, JDK 22+,
# go, and the .NET 8 SDK (set DOTNET=/path/to/dotnet or SKIP_CSHARP=1).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

PROFILE_DIR="${SERENGETI_FFI_PROFILE_DIR:-release}"
if [ "$PROFILE_DIR" = "release" ]; then
    cargo build --release -p serengeti-ffi --locked
else
    cargo build -p serengeti-ffi --locked
fi

case "$(uname -s)" in
Darwin) LIB_NAME="libserengeti.dylib" ;;
MINGW* | MSYS* | CYGWIN*) LIB_NAME="serengeti.dll" ;;
*) LIB_NAME="libserengeti.so" ;;
esac
LIB_DIR="$ROOT/target/$PROFILE_DIR"
export SERENGETI_LIBRARY="$LIB_DIR/$LIB_NAME"
[ -f "$SERENGETI_LIBRARY" ] || {
    echo "missing $SERENGETI_LIBRARY" >&2
    exit 1
}
echo "==> native library: $SERENGETI_LIBRARY"

if ! cmp -s sdks/c/include/serengeti.h sdks/go/serengeti.h; then
    echo "sdks/go/serengeti.h is out of sync with sdks/c/include/serengeti.h" >&2
    exit 1
fi

cargo_version="$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)"
conan_version="$(sed -n 's/^    version = "\(.*\)"/\1/p' sdks/c/conanfile.py | head -1)"
if [ "$conan_version" != "$cargo_version" ]; then
    echo "sdks/c/conanfile.py version '$conan_version' does not match Cargo.toml '$cargo_version'" >&2
    exit 1
fi

echo "==> C/C++ header smoke test"
CC_BIN="${CC:-cc}"
C_EXAMPLE="$(mktemp "${TMPDIR:-/tmp}/serengeti-c-example.XXXXXX")"
C_TEST="$(mktemp "${TMPDIR:-/tmp}/serengeti-c-test.XXXXXX")"
JAVA_TMP=""
C_PREFIX=""
cleanup() {
    rm -f "$C_EXAMPLE" "$C_TEST"
    if [ -n "$JAVA_TMP" ]; then rm -rf "$JAVA_TMP"; fi
    if [ -n "$C_PREFIX" ]; then rm -rf "$C_PREFIX"; fi
}
trap cleanup EXIT
"$CC_BIN" -std=c11 -Wall -Wextra -Werror -Isdks/c/include sdks/c/example.c \
    -L"$LIB_DIR" -lserengeti -Wl,-rpath,"$LIB_DIR" -o "$C_EXAMPLE"
"$C_EXAMPLE"
"$CC_BIN" -std=c11 -Wall -Wextra -Werror -Isdks/c/include sdks/c/test.c \
    -L"$LIB_DIR" -lserengeti -Wl,-rpath,"$LIB_DIR" -o "$C_TEST"
"$C_TEST"
C_PREFIX="$(mktemp -d)"
make -C sdks/c install PREFIX="$C_PREFIX" >/dev/null
if command -v pkg-config >/dev/null 2>&1; then
    PC_PATH="$C_PREFIX/lib/pkgconfig"
    PC_CFLAGS="$(PKG_CONFIG_PATH="$PC_PATH" pkg-config --cflags serengeti)"
    PC_LIBS="$(PKG_CONFIG_PATH="$PC_PATH" pkg-config --libs serengeti)"
    # shellcheck disable=SC2086
    "$CC_BIN" -std=c11 -Wall -Wextra -Werror $PC_CFLAGS sdks/c/example.c \
        $PC_LIBS -Wl,-rpath,"$C_PREFIX/lib" -o "$C_TEST"
    "$C_TEST"
fi

echo "==> Python SDK"
PYTHONPATH=sdks/python python3 -m unittest discover -s sdks/python/tests -v
PYTHONPATH=sdks/python python3 sdks/python/examples/pubsub.py

echo "==> Node.js SDK"
node sdks/node/scripts/build-addon.js
node --test sdks/node/test/embed.test.js
node sdks/node/examples/pubsub.js

echo "==> Java SDK"
JAVA_TMP="$(mktemp -d)"
javac -d "$JAVA_TMP/test" \
    sdks/java/src/main/java/io/serengeti/SerengetiBroker.java \
    sdks/java/test/io/serengeti/MiniMqttClient.java \
    sdks/java/test/io/serengeti/EmbeddedBrokerTest.java
java --enable-native-access=ALL-UNNAMED -cp "$JAVA_TMP/test" io.serengeti.EmbeddedBrokerTest
javac -d "$JAVA_TMP/example" \
    sdks/java/src/main/java/io/serengeti/SerengetiBroker.java \
    sdks/java/examples/PubSubExample.java
java --enable-native-access=ALL-UNNAMED -cp "$JAVA_TMP/example" PubSubExample

echo "==> Go SDK"
(
    cd sdks/go
    export CGO_LDFLAGS="-L$LIB_DIR -Wl,-rpath,$LIB_DIR"
    go test -count=1 -v ./...
    go run ./cmd/example
)

echo "==> C# SDK"
if [ "${SKIP_CSHARP:-0}" = "1" ]; then
    echo "SKIP_CSHARP=1: skipping"
else
    DOTNET_BIN="${DOTNET:-dotnet}"
    if ! command -v "$DOTNET_BIN" >/dev/null 2>&1; then
        echo "dotnet not found (set DOTNET=/path/to/dotnet or SKIP_CSHARP=1)" >&2
        exit 1
    fi
    DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1 DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1 \
        "$DOTNET_BIN" run --project sdks/csharp/tests/Serengeti.Tests/Serengeti.Tests.csproj -c Release
    DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1 DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1 \
        "$DOTNET_BIN" run --project sdks/csharp/examples/PubSubExample/PubSubExample.csproj -c Release
fi

echo "all SDK tests passed"
