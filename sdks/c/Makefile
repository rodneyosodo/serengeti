# Build, test and install the Serengeti C SDK.
#
# Usage (from sdks/c or with -C sdks/c):
#   make build
#   make test
#   make install PREFIX=/usr/local
#   make uninstall PREFIX=/usr/local

ROOT := $(abspath ../..)
CARGO ?= cargo
CC ?= cc
CFLAGS ?= -std=c11 -Wall -Wextra -Werror
VERSION := $(shell sed -n 's/^version = "\(.*\)"/\1/p' "$(ROOT)/crates/serengeti/Cargo.toml" | head -1)
BUILD_DIR := $(ROOT)/target/release

PREFIX ?= /usr/local
LIBDIR ?= $(PREFIX)/lib
INCLUDEDIR ?= $(PREFIX)/include
PKGCONFIGDIR ?= $(LIBDIR)/pkgconfig
CMAKECONFIGDIR ?= $(LIBDIR)/cmake/serengeti
DESTDIR ?=

UNAME_S := $(shell uname -s)
ifeq ($(OS),Windows_NT)
  SHARED_LIB := serengeti.dll
  STATIC_LIB := serengeti.lib
  PRIVATE_LIBS :=
else ifeq ($(UNAME_S),Darwin)
  SHARED_LIB := libserengeti.dylib
  STATIC_LIB := libserengeti.a
  PRIVATE_LIBS := -lpthread -lm
else
  SHARED_LIB := libserengeti.so
  STATIC_LIB := libserengeti.a
  PRIVATE_LIBS := -ldl -lpthread -lm
endif

.PHONY: all build test install uninstall

all: build

build:
	$(CARGO) build --release --locked --manifest-path "$(ROOT)/Cargo.toml" -p serengeti-ffi

test: build
	$(CC) $(CFLAGS) -Iinclude example.c -L"$(BUILD_DIR)" -lserengeti \
		-Wl,-rpath,"$(BUILD_DIR)" -o "$(BUILD_DIR)/serengeti-c-example"
	"$(BUILD_DIR)/serengeti-c-example"
	$(CC) $(CFLAGS) -Iinclude test.c -L"$(BUILD_DIR)" -lserengeti \
		-Wl,-rpath,"$(BUILD_DIR)" -o "$(BUILD_DIR)/serengeti-c-test"
	"$(BUILD_DIR)/serengeti-c-test"

install: build
	install -d "$(DESTDIR)$(INCLUDEDIR)" "$(DESTDIR)$(LIBDIR)" \
		"$(DESTDIR)$(PKGCONFIGDIR)" "$(DESTDIR)$(CMAKECONFIGDIR)"
	install -m 644 include/serengeti.h "$(DESTDIR)$(INCLUDEDIR)/serengeti.h"
	install -m 755 "$(BUILD_DIR)/$(SHARED_LIB)" "$(DESTDIR)$(LIBDIR)/$(SHARED_LIB)"
	@if [ "$(UNAME_S)" = "Darwin" ]; then \
		install_name_tool -id "$(LIBDIR)/$(SHARED_LIB)" "$(DESTDIR)$(LIBDIR)/$(SHARED_LIB)" && \
		codesign --force --sign - "$(DESTDIR)$(LIBDIR)/$(SHARED_LIB)"; \
	fi
	@set -e; \
	for f in "$(BUILD_DIR)/$(STATIC_LIB)" "$(BUILD_DIR)/serengeti.dll.lib"; do \
		if [ -f "$$f" ]; then install -m 644 "$$f" "$(DESTDIR)$(LIBDIR)/$$(basename "$$f")"; fi; \
	done
	sed -e 's|@PREFIX@|$(PREFIX)|g' \
		-e 's|@LIBDIR@|$(LIBDIR)|g' \
		-e 's|@INCLUDEDIR@|$(INCLUDEDIR)|g' \
		-e 's|@VERSION@|$(VERSION)|g' \
		-e 's|@PRIVATE_LIBS@|$(PRIVATE_LIBS)|g' \
		serengeti.pc.in > "$(DESTDIR)$(PKGCONFIGDIR)/serengeti.pc"
	sed -e 's|@VERSION@|$(VERSION)|g' \
		-e 's|@INCLUDEDIR@|$(INCLUDEDIR)|g' \
		-e 's|@LIBDIR@|$(LIBDIR)|g' \
		cmake/serengetiConfig.cmake.in > "$(DESTDIR)$(CMAKECONFIGDIR)/serengetiConfig.cmake"
	sed -e 's|@VERSION@|$(VERSION)|g' \
		cmake/serengetiConfigVersion.cmake.in > "$(DESTDIR)$(CMAKECONFIGDIR)/serengetiConfigVersion.cmake"

uninstall:
	rm -f "$(DESTDIR)$(INCLUDEDIR)/serengeti.h" \
		"$(DESTDIR)$(LIBDIR)/$(SHARED_LIB)" \
		"$(DESTDIR)$(LIBDIR)/$(STATIC_LIB)" \
		"$(DESTDIR)$(LIBDIR)/serengeti.dll.lib" \
		"$(DESTDIR)$(PKGCONFIGDIR)/serengeti.pc" \
		"$(DESTDIR)$(CMAKECONFIGDIR)/serengetiConfig.cmake" \
		"$(DESTDIR)$(CMAKECONFIGDIR)/serengetiConfigVersion.cmake"
