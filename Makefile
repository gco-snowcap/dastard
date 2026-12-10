GOCMD=go
GOFMT=$(GOCMD) fmt
GOGET=$(GOCMD) get
GOBUILD=$(GOCMD) build
GOCLEAN=$(GOCMD) clean
GOTEST=$(GOCMD) test
BINARY_NAME=dastard
STATIC_NAME=dastard_static

# The following uses the pure-Go "net" package netgo, instead of the usual link against C libraries.
# Added March 7, 2023 to make the Dastard binary more portable. But you can change to "NETGO=" to
# go back to the old way, if it seems useful.
BUILDTAGS=netgo
TAGS = -tags "$(BUILDTAGS)"

.PHONY: all build install test clean run deps static libzmq

# Dastard links libzmq statically, built from source by "make libzmq" without libsodium, CURVE security or any
# other optional library. Building needs a C++ compiler, make, curl and pkg-config; running needs no libzmq.
LIBZMQ_VERSION=4.3.5
LIBZMQ_SHA256=6653ef5910f17954861fe72332e68b03ca6e4d9c7160eb3a8de5a5a913bfab43
LIBZMQ_DIR=$(CURDIR)/build/libzmq
LIBZMQ=$(LIBZMQ_DIR)/lib/libzmq.a
SHA256SUM=$(if $(filter darwin,$(OS_NAME)),shasum -a 256,sha256sum)
export PKG_CONFIG_PATH=$(LIBZMQ_DIR)/lib/pkgconfig
# cgo's pkg-config asks for the shared-library flags; a static libzmq also needs the C++ runtime it was built with.
export CGO_LDFLAGS=$(filter-out -lzmq,$(shell PKG_CONFIG_PATH=$(PKG_CONFIG_PATH) pkg-config --static --libs-only-l libzmq 2>/dev/null))

BUILDDATE := $(shell date '+%a, %e %b %Y %H:%M:%S %z')
GITHASH := $(shell git rev-parse --short HEAD)
GITDATE := $(shell git log -1 --pretty=format:"%ad" --date=format:"%a, %e %b %Y %H:%M:%S %z")

GLOBALVARIABLES=-X 'main.buildDate=$(BUILDDATE)' -X main.githash=$(GITHASH) -X 'main.gitdate=$(GITDATE)'
GOLINKFLAGS=-ldflags "$(GLOBALVARIABLES)"
build: $(BINARY_NAME)
all: test build install

$(BINARY_NAME): Makefile *.go cmd/dastard/dastard.go */*.go internal/*/*.go $(LIBZMQ)
	$(GOBUILD) $(GOLINKFLAGS) $(TAGS) -o $(BINARY_NAME) cmd/dastard/dastard.go

test: $(LIBZMQ)
	$(GOFMT) ./...
	$(GOTEST) $(NETGO) $(TESTFLAGS) -v ./...

clean:
	$(GOCLEAN)
	rm -f $(BINARY_NAME)

libzmq: $(LIBZMQ)

$(LIBZMQ):
	mkdir -p build
	curl -sSL -o build/zeromq-$(LIBZMQ_VERSION).tar.gz \
		https://github.com/zeromq/libzmq/releases/download/v$(LIBZMQ_VERSION)/zeromq-$(LIBZMQ_VERSION).tar.gz
	echo "$(LIBZMQ_SHA256)  build/zeromq-$(LIBZMQ_VERSION).tar.gz" | $(SHA256SUM) -c
	tar -xzf build/zeromq-$(LIBZMQ_VERSION).tar.gz -C build
	cd build/zeromq-$(LIBZMQ_VERSION) && ./configure --prefix=$(LIBZMQ_DIR) --enable-static --disable-shared \
		--disable-curve --disable-curve-keygen --disable-libbsd --disable-perf --without-docs --disable-Werror
	$(MAKE) -C build/zeromq-$(LIBZMQ_VERSION) install

run: build
	./$(BINARY_NAME)

deps:
	$(GOGET) -v -t ./...

install: build
	cp -p $(BINARY_NAME) `go env GOPATH`/bin/

# EXPERIMENTAL: build a statically linked dastard binary with "make static".
# make static will _always_ rebuild the binary, and always with static linking
# The magic below won't make static binaries on Mac OS X (Darwin) at this time, so error on Macs.
STATICLDFLAGS=-ldflags "-linkmode external -extld g++ -extldflags '-static' $(GLOBALVARIABLES)"
OS_NAME := $(shell uname -s | tr A-Z a-z)
static: $(STATIC_NAME)

$(STATIC_NAME): Makefile *.go cmd/dastard/dastard.go */*.go $(LIBZMQ)
ifeq ($(OS_NAME),darwin)
	$(error Cannot build static binary on Mac OS)
endif
	$(GOBUILD) $(STATICLDFLAGS) $(NETGO) -o $(BINARY_NAME) cmd/dastard/dastard.go
