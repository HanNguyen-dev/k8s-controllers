IMG ?= controller:latest
KUBECTL ?= kubectl

.PHONY: all build test lint fmt manifests run docker-build install uninstall deploy undeploy

all: build

build: ## Build the operator binary
	cargo build --release

test: ## Run unit tests
	cargo test

lint: ## Run clippy and check formatting
	cargo fmt --check
	cargo clippy --all-targets -- -D warnings

fmt:
	cargo fmt

manifests: ## Regenerate the CRD from the Rust types
	cargo run -q -- crd > config/crd/memcached.yaml

run: manifests install ## Run the controller locally against the current kubeconfig
	cargo run

docker-build:
	docker build -t $(IMG) .

install: manifests ## Install the CRD into the cluster
	$(KUBECTL) apply -f config/crd/memcached.yaml

uninstall:
	$(KUBECTL) delete --ignore-not-found -f config/crd/memcached.yaml

deploy: manifests ## Deploy the controller (set IMG)
	cd config && $(KUBECTL) kustomize . | sed "s#image: controller:latest#image: $(IMG)#" | $(KUBECTL) apply -f -

undeploy:
	$(KUBECTL) delete --ignore-not-found -k config
