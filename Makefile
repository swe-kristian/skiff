GO ?= go

.PHONY: build test race vet clean

build:
	$(GO) build ./...

test:
	$(GO) test ./...

race:
	$(GO) test ./... -race -count=1

vet:
	$(GO) vet ./...

clean:
	rm -rf bin
