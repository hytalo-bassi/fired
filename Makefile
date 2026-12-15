# fired — build, test, install
#
# Targets:
#   make build        Build fired and firedctl in release mode
#   make test         Run the Rust test suite
#   make install      Build and install fired + firedctl
#   make uninstall    Remove installed fired + firedctl binaries
#   make clean        Remove Cargo build artifacts
#   make help         Show available targets and variables
#
# Install location:
#   Regular user: $(HOME)/.local/bin
#   Root / sudo:  /usr/local/bin
#
# Overrides:
#   PREFIX=...        Install prefix (default: user ~/.local, root /usr/local)
#   BINDIR=...        Binary directory (default: $(PREFIX)/bin)
#   DESTDIR=...       Stage installation under this prefix (packaging)
#   CARGO=...         Cargo executable (default: cargo)

SHELL := /bin/sh

CARGO ?= cargo
DESTDIR ?=

# Root installs go to /usr/local; regular users get a per-user copy in ~/.local.
ROOT_INSTALL := $(if $(filter 0,$(shell id -u 2>/dev/null || echo 1)),1,0)
ifeq ($(ROOT_INSTALL),1)
PREFIX ?= /usr/local
else
PREFIX ?= $(HOME)/.local
endif

BINDIR ?= $(PREFIX)/bin
BINARIES := fired firedctl

.PHONY: all build test install uninstall clean help

all: build

build:
	$(CARGO) build --release --locked

test:
	$(CARGO) test --locked

install: build
	install -d "$(DESTDIR)$(BINDIR)"
	@for bin in $(BINARIES); do \
		install -m 0755 "target/release/$$bin" "$(DESTDIR)$(BINDIR)/$$bin"; \
		echo "ok: $(DESTDIR)$(BINDIR)/$$bin"; \
	done
	@if [ "$(ROOT_INSTALL)" = "1" ]; then \
		echo "installed $(BINARIES) system-wide to $(DESTDIR)$(BINDIR)"; \
	else \
		echo "installed $(BINARIES) for user to $(DESTDIR)$(BINDIR)"; \
	fi

uninstall:
	@for bin in $(BINARIES); do \
		target="$(DESTDIR)$(BINDIR)/$$bin"; \
		if [ -e "$$target" ] || [ -L "$$target" ]; then \
			rm -f "$$target"; \
			echo "removed: $$target"; \
		else \
			echo "skip: $$target (not installed)"; \
		fi; \
	done

clean:
	$(CARGO) clean

help:
	@printf '%s\n' \
		'fired' \
		'' \
		'Usage: make <target> [VARIABLE=value]' \
		'' \
		'Targets:' \
		'  build         Build fired and firedctl in release mode' \
		'  test          Run the Rust test suite' \
		'  install       Build and install fired + firedctl (user ~/.local/bin, root /usr/local/bin)' \
		'  uninstall     Remove installed fired + firedctl binaries' \
		'  clean         Remove Cargo build artifacts' \
		'  help          Show this help' \
		'' \
		'Variables:' \
		'  PREFIX        Install prefix (default: $$HOME/.local for user, /usr/local for root)' \
		'  BINDIR        Binary directory (default: $$PREFIX/bin)' \
		'  DESTDIR       Stage installation under this prefix' \
		'  CARGO         Cargo executable (default: cargo)'
