SHELL := /bin/bash
.PHONY: build-app app test-app-race

build-app:
	go build -o ./bin/app ./cmd/.
	chmod +x ./bin/app

app: build-app
	./bin/app

test-app-race:
	go clean -testcache
	go test -race -v ./...
