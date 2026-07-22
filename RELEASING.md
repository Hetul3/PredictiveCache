# Releasing PredictiveCache

The Go module path is:

```text
github.com/Hetul3/PredictiveCache
```

The GitHub repository must use that exact owner and repository name so Go
tools can resolve the module.

## Initial Release

The public API is still pre-v1, so the recommended first release is `v0.1.0`.
Version-zero releases communicate that compatibility may still change.

After creating the public repository and reviewing the uncommitted files:

```sh
git add .
git commit -m "Initial PredictiveCache release"
git branch -M main
git remote add origin git@github.com:Hetul3/predictivecache.git
git push -u origin main

git tag -a v0.1.0 -m "PredictiveCache v0.1.0"
git push origin v0.1.0
```

Do not move or overwrite a published tag. Publish a new semantic version for
every subsequent release.

Ask the public Go proxy to index the release:

```sh
GOPROXY=proxy.golang.org go list -m github.com/Hetul3/PredictiveCache@v0.1.0
```

Package documentation should then become available at:

```text
https://pkg.go.dev/github.com/Hetul3/PredictiveCache
```

Indexing may not be immediate. The repository must be public, the tag must be
pushed, and the tagged commit must contain the matching `module` directive.

## Release Checklist

```sh
gofmt -w .
go mod tidy
go test ./...
CGO_ENABLED=0 go test ./...
go test -race ./...
go vet ./...
go mod verify
./scripts/test-postgres-integration.sh
PCACHE_GO_TEST_FLAGS=-race ./scripts/test-postgres-integration.sh
```

Also run the real demo and review benchmark claims:

```sh
./scripts/run-demo.sh
go run ./cmd/pcache-bench -requests 1200 -seed 7 -write-percent 0 -noise-percent 0
```

Use semantic version tags:

- `v0.x.y`: pre-stable development;
- patch: compatible bug fixes;
- minor: compatible features;
- `v1.0.0`: stable public API commitment;
- `v2.0.0` and later: breaking releases require a matching `/v2` module path.
