VERSION ?= $(shell grep '^version' Cargo.toml | head -1 | cut -d'"' -f2)
DOCKER_IMAGE_NAME_PREFIX ?= ghcr.io/rodneyosodo/serengeti

.PHONY: all clean docker docker_push latest release

all: build

build:
	cargo build --release

run:
	cargo run --release

test:
	cargo test

clean:
	rm -rf target
	cargo clean

define make_docker
	docker build \
		--no-cache \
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
