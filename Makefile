BINARY := bin/tgfuse

.PHONY: all build test vet race check install clean

all: build

build:
	go build -o $(BINARY) ./cmd/tgfuse

test:
	go test ./...

vet:
	go vet ./...

race:
	go test -race ./...

# The AGENTS.md gate: build + vet + race tests must all pass.
check: vet race
	go build ./...

install:
	go install ./cmd/tgfuse

clean:
	rm -rf bin/