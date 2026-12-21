VERSION ?= $(shell grep '^version' crates/serengeti/Cargo.toml | head -1 | cut -d'"' -f2)
REVISION ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
CREATED ?= $(shell date -u +'%Y-%m-%dT%H:%M:%SZ')
DOCKER_IMAGE_NAME_PREFIX ?= ghcr.io/rodneyosodo/serengeti

.PHONY: all clean docker docker_push latest release print-meta wasm wasm-test wasm-bench ffi sdk-test embedded-bench package

all: build

build:
	cargo build --release -p serengeti --bin serengeti

run:
	cargo run --release -p serengeti --

test:
	cargo test

wasm:
	cargo build --release -p serengeti --bin serengeti --target wasm32-wasip2

wasm-test:
	bash tests/wasm-smoke.sh

wasm-bench:
	bash benchmark/wasm-compare.sh

ffi:
	cargo build --release -p serengeti-ffi

sdk-test: ffi
	bash sdks/test.sh

embedded-bench:
	bash benchmark/embedded-compare.sh

package:
	cargo package --locked -p serengeti

clean:
	rm -rf target
	cargo clean

print-meta:
	@echo "version=$(VERSION)"
	@echo "revision=$(REVISION)"
	@echo "created=$(CREATED)"

define make_docker
	docker build \
		--no-cache \
		--build-arg VERSION=$(VERSION) \
		--build-arg REVISION=$(REVISION) \
		--build-arg CREATED=$(CREATED) \
		-t $(DOCKER_IMAGE_NAME_PREFIX):latest \
		-t $(DOCKER_IMAGE_NAME_PREFIX):$(VERSION) \
		-f Dockerfile .
endef

define docker_push
	docker push $(DOCKER_IMAGE_NAME_PREFIX):$(1)
endef

docker:
	$(call make_docker)

docker_push: docker
	$(call docker_push,latest)

latest: docker
	$(call docker_push,latest)

release: docker
	$(call docker_push,$(VERSION))
	$(call docker_push,latest)
