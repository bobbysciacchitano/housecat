.PHONY: help run build fmt check vuln docker

VERSION ?= $(shell git describe --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X github.com/bobbysciacchitano/housecat/internal/version.Version=$(VERSION)

help: ## List the commands
	@awk -F ':.*## ' '/^[a-z]+:.*## / { printf "  %-8s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

run: ## Run the emulator
	go run ./cmd/housecat serve

build: ## Build bin/housecat
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/housecat ./cmd/housecat

fmt: ## Format the code
	gofmt -w cmd internal

check: fmt ## Format, vet and test
	go vet ./...
	go test -race ./...

vuln: ## Look for known vulnerabilities
	go run golang.org/x/vuln/cmd/govulncheck@latest ./...

docker: ## Build the image, housecat
	docker build --build-arg VERSION=$(VERSION) --tag housecat .
