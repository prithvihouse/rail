# Pinned code-generation tool versions. CI uses the same targets.
PROTOC_VERSION             := 36.2
PROTOC_GEN_GO_VERSION      := v1.36.12
PROTOC_GEN_GO_GRPC_VERSION := v1.6.2

TOOLS := $(CURDIR)/.tools
UNAME_S := $(shell uname -s)
UNAME_M := $(shell uname -m)
ifeq ($(UNAME_S),Darwin)
  PROTOC_OS := osx
else
  PROTOC_OS := linux
endif
ifeq ($(UNAME_M),arm64)
  PROTOC_ARCH := aarch_64
else ifeq ($(UNAME_M),aarch64)
  PROTOC_ARCH := aarch_64
else
  PROTOC_ARCH := x86_64
endif
PROTOC_ZIP := protoc-$(PROTOC_VERSION)-$(PROTOC_OS)-$(PROTOC_ARCH).zip

ITER ?= 50
SEED ?= 1
FSYNC ?= always,batch

.PHONY: build test fuzz proto tools crashtest bench up down ledger-test ledger-crashtest reconcile clean

build:
	go build -o bin/ ./cmd/...

test:
	go vet ./...
	go test -race ./...

fuzz:
	go test ./internal/storage -run '^$$' -fuzz FuzzParseRecord -fuzztime 30s
	go test ./internal/storage -run '^$$' -fuzz FuzzRecover -fuzztime 30s

tools: $(TOOLS)/bin/protoc $(TOOLS)/bin/protoc-gen-go $(TOOLS)/bin/protoc-gen-go-grpc

$(TOOLS)/bin/protoc:
	mkdir -p $(TOOLS)
	curl -sSL -o $(TOOLS)/$(PROTOC_ZIP) https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/$(PROTOC_ZIP)
	cd $(TOOLS) && unzip -o -q $(PROTOC_ZIP) && rm $(PROTOC_ZIP)

$(TOOLS)/bin/protoc-gen-go:
	GOBIN=$(TOOLS)/bin go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)

$(TOOLS)/bin/protoc-gen-go-grpc:
	GOBIN=$(TOOLS)/bin go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

proto: tools
	PATH=$(TOOLS)/bin:$$PATH protoc -I api/proto \
		--go_out=api/gen --go_opt=paths=source_relative \
		--go-grpc_out=api/gen --go-grpc_opt=paths=source_relative \
		api/proto/rail/v1/broker.proto

# Builds raild with crash points compiled in, then runs the harness.
crashtest:
	go build -tags failpoints -o bin/raild-fp ./cmd/raild
	go build -o bin/crashtest ./cmd/crashtest
	bin/crashtest -raild bin/raild-fp -iter $(ITER) -seed $(SEED) -fsync $(FSYNC)

clean:
	rm -rf bin
