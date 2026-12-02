# Decisions

Design choices made while building Rail, with the trade-offs. Newest at the bottom.

## D1. Pinned code generators, committed output

`protoc` 36.2, `protoc-gen-go` v1.36.12 and `protoc-gen-go-grpc` v1.6.2 are
pinned in the Makefile and installed into `.tools/` (git-ignored) by
`make tools`. The generated code in `api/gen` is committed so the project
builds with only the Go toolchain.
