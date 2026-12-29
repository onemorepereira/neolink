# Makefile for iterating the neolink fork on the home k3s lab.
#
# Pattern (one per app repo, per k3s/README.md "Building and pushing custom images"):
#   make image          # build the native (FROM scratch) image locally
#   make push           # build + push registry.home.devoops.co/neolink:<sha>
#   make version        # print the short git SHA used as the image tag
#
# Requires: podman, git, a rust toolchain (the native image builds on
# rust:1.91.0-alpine3.22 inside podman, so no local Rust is needed).

REGISTRY   ?= registry.home.devoops.co
IMAGE      ?= $(REGISTRY)/neolink
DOCKERFILE ?= Dockerfile.native
PLATFORM   ?= linux/amd64
SHA        := $(shell git rev-parse --short HEAD 2>/dev/null || echo dirty)
TAG        ?= $(SHA)

.PHONY: help image push version clean check test

help:
	@echo "Targets:"
	@echo "  image    - build the native image locally (tagged $(IMAGE):$(TAG))"
	@echo "  push     - build and push to the home registry"
	@echo "  version  - print the image tag (short git SHA)"
	@echo "  check    - cargo check for both backends (needs local Rust)"
	@echo "  test     - cargo test for both backends (needs local Rust + GStreamer deps)"
	@echo "  clean    - remove the local image"

version:
	@echo $(TAG)

image:
	podman build --platform $(PLATFORM) \
		--tag $(IMAGE):$(TAG) \
		--file $(DOCKERFILE) .
	podman tag $(IMAGE):$(TAG) $(IMAGE):latest

push: image
	podman push $(IMAGE):$(TAG)
	podman push $(IMAGE):latest


check:
	cargo check --locked --workspace
	cargo check --locked --workspace --no-default-features --features native-rtsp,api

test:
	cargo test --locked --workspace
	cargo test --locked --workspace --features native-rtsp,pushnoti

clean:
	podman rmi $(IMAGE):$(TAG) $(IMAGE):latest 2>/dev/null || true
