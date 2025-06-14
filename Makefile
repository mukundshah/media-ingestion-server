GOCMD=go
GOBUILD=$(GOCMD) build
GOGET=$(GOCMD) get
GOCLEAN=$(GOCMD) clean
GOMOD=$(GOCMD) mod
GOBIN=$(shell go env GOBIN)
BINARY_NAME=bin/server
MAIN_FILE=cmd/server/main.go

BUILD_FLAGS=-gcflags "all=-N -l"

all: generate build

build:
	$(GOBUILD) $(BUILD_FLAGS) -o $(BINARY_NAME) $(MAIN_FILE)

dev:
	go install github.com/air-verse/air@latest
	$(GOBIN)/air

run:
	$(GOCMD) run $(MAIN_FILE)

clean:
	$(GOCLEAN)
	rm -f $(BINARY_NAME)

tidy:
	$(GOMOD) tidy
