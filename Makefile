.PHONY: build test fmt
build:
	CGO_ENABLED=0 go build -o bin/korpus .
test:
	CGO_ENABLED=0 go vet ./... && CGO_ENABLED=0 go test ./...
fmt:
	gofmt -w $$(find . -name '*.go')
