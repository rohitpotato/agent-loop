# Go runs in Docker, so nothing but Docker is needed locally.
GO = docker run --rm -v "$(CURDIR)":/src -v agentloop-gomod:/go/pkg/mod \
	-v agentloop-gocache:/root/.cache/go-build -w /src golang:1.27

.PHONY: build test vet images db sandboxd run

build:
	$(GO) go build ./...

vet:
	$(GO) go vet ./...

test:
	$(GO) go test -race ./...

images:
	docker build --target loop -t ghcr.io/rohitpotato/agent-loop:local .
	docker build --target sandbox -t ghcr.io/rohitpotato/agent-sandbox:local .

# Local Postgres on :5432 (matches .env.example).
db:
	docker run -d --name agentloop-db -p 5432:5432 \
		-e POSTGRES_PASSWORD=dev -e POSTGRES_DB=agentloop postgres:15.5

# Local sandbox daemon on :8080 (dev token, no isolation between sessions).
# kubectl inside it uses KUBECONFIG_FILE (default: the read-only agent kubeconfig).
KUBECONFIG_FILE ?= $(HOME)/.kube/agent-read-only.yaml
sandboxd:
	docker build --target sandbox -t ghcr.io/rohitpotato/agent-sandbox:local .
	docker run --rm -p 8080:8080 -e SANDBOXD_DEV_TOKEN=dev-token \
		-e KUBECONFIG=/kubeconfig -v $(KUBECONFIG_FILE):/kubeconfig:ro ghcr.io/rohitpotato/agent-sandbox:local

# The loop, reading .env.
run:
	docker run --rm --env-file .env \
		-v "$(CURDIR)":/src -v agentloop-gomod:/go/pkg/mod -v agentloop-gocache:/root/.cache/go-build \
		-w /src golang:1.27 go run ./cmd/loop
