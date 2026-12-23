# Runtime developer shortcuts
#
# Usage:
#   make programs     - Build SBPFv3 Solana programs into target/deploy
#   make node         - Build tape-node release binary with metrics enabled
#   make node-rocks   - Build the RocksDB node as target/release/tape-node-rocks
#   make migrate      - Build tape-migrate, the offline store migration tool, on RocksDB
#   make rocks-check  - Test and compile the RocksDB store, which no other target builds
#   make privacy-check - Build tape-privacy for the browser, which no other target does
#   make explorer     - Run tests for the explorer API and server crates
#   make explorer-check - Check explorer server, browser wasm, and dependency firewall
#   make explorer-dev - Run the live explorer with dx serve (hot reload)
#   make localnet      - Build the localnet orchestrator release binary
#   make reset        - Remove local validator ledger + localnet state
#   make run-solana   - Start the local solana-test-validator with programs loaded
#   make run-localnet  - Run localnet against the local validator
#   make run-cache    - Run the rpc-cache in front of the local validator (block durability)
#   make run-explorer - Serve the explorer through the rpc-cache (EXPLORER_RPC to override)
#   make run-localnet-samply - Profile the release localnet orchestrator with samply
#   make run-localnet-upload-file - Upload a large file against the running localnet
#   make run-devnet   - Run the in-process devnet TUI (release build, no profiler)
#   make run-devnet-debug - Run the devnet TUI with debug symbols, for attaching tapedbg
#   make run-devnet-samply - Profile the release devnet binary with samply
#
# Remote localnet deployment (see tools/tape-network/README.md):
#   make admin        - Build tape-admin release binary
#   make network      - Build tape-network release binary
#   make ctl          - Build tape-ctl (operator) CLI release binary
#   make tape         - Build tape (end-user) CLI release binary
#   make node-linux   - Build tape-node for x86_64 Linux (native on Linux; on
#                       macOS builds inside a linux container via docker)
#   make ctl-linux    - Same, for tape-ctl
#   make node-rocks-linux - Same, for the RocksDB node, as tape-node-rocks
#   make migrate-linux - Same, for tape-migrate
#   make cache-linux  - Same, for rpc-cache
#   make gateway-linux - Same, for tape-gateway on RocksDB
#   make explorer-linux - The live explorer: server and browser app, by dx
#   make dashboard-linux - The live dashboard: server and browser app, by dx
#   make moderation-linux - Same, for tape-moderation
#   make linux-binaries - All seven Linux deploy binaries (RocksDB node, ctl, cache, gateway, explorer, dashboard, moderation)
#   make deploy-tools - All of the above plus the Solana programs
#   make public-manifests - Generate Cargo.public.toml and Cargo.public.lock for public repo rollout
#   make public-manifests-check - Generate public manifests and verify `cargo check --locked` on stripped public tree
#   make install      - `cargo install` tape-node, tape-ctl, tape-admin,
#                       tape-network, and tape into ~/.cargo/bin
#   make uninstall    - Remove every installed tape binary
#
# Optional overrides:
#   LOCALNET_RPC_URL=http://127.0.0.1:8899
#   LOCALNET_API_PORT=9000
#   LOCALNET_NODES=3
#   LOCALNET_NODE_BINARY_FOR="0=target/release/tape-node-rocks"
#   EXPLORER_BIND=127.0.0.1:8080
#   EXPLORER_RPC=http://127.0.0.1:8890?api=local
#   CACHE_BIND=127.0.0.1:8890

PROGRAMS_DIR := solana/programs
LOCALNET_DATA_DIR ?= target/localnet
LOCALNET_RPC_URL ?= http://127.0.0.1:8899
LOCALNET_API_PORT ?= 9000
LOCALNET_NODES ?= 25
LOCALNET_NODE_BINARY ?= target/release/tape-node
# Nodes that run on another binary, as space separated id=path pairs.
LOCALNET_NODE_BINARY_FOR ?=
LOCALNET_ADMIN_KEYPAIR ?= $(LOCALNET_DATA_DIR)/admin.json
LOCALNET_FILE_SIZE_BYTES ?= 1073741824
LOCALNET_UPLOAD_EPOCHS ?= 4

# rpc-cache sits in front of the validator so readers that fall behind the
# validator's prune window can still fetch old blocks. Listens on its own port
# (the validator owns 8899) and forwards to the validator upstream.
CACHE_BIND ?= 127.0.0.1:8890
CACHE_UPSTREAM ?= $(LOCALNET_RPC_URL)
CACHE_API_KEY ?= local
CACHE_STORE ?= $(CURDIR)/target/rpc-cache-local.db
CACHE_CONFIG ?= $(CURDIR)/solana/rpc-cache/rpc-cache.local.yaml

# Explorer reads through the rpc-cache, not the validator directly, so it can
# tail blocks the validator has already pruned. Override EXPLORER_RPC with
# $(LOCALNET_RPC_URL) to bypass the cache and hit the validator directly.
EXPLORER_BIND ?= 127.0.0.1:8080
EXPLORER_DB ?= $(CURDIR)/target/explorer-local.sqlite3
EXPLORER_RPC ?= http://$(CACHE_BIND)?api=$(CACHE_API_KEY)

UNAME_S := $(shell uname -s)

.PHONY: programs node node-rocks migrate rocks-check privacy-check node-rocks-linux migrate-linux explorer explorer-check explorer-dev cache localnet reset run-solana run-localnet run-cache run-explorer run-localnet-samply run-localnet-upload-file run-devnet run-devnet-debug run-devnet-samply admin network ctl tape tape-linux ctl-linux node-linux cache-linux gateway-linux explorer-linux dashboard-linux dashboard-check dashboard-dev moderation-linux linux-binaries s3-bench deploy-tools public-manifests public-manifests-check install uninstall

programs:
	$(MAKE) -C $(PROGRAMS_DIR) build

node:
	cargo build --release -p tape-node --features metrics

# Both builds land on target/release/tape-node, so the RocksDB one is copied to
# its own name and the default one is built again over it.
node-rocks:
	cargo build --release -p tape-node --features "metrics rocks"
	cp target/release/tape-node target/release/tape-node-rocks
	cargo build --release -p tape-node --features metrics

# Every migration so far is for RocksDB stores, so the binary needs the
# feature. It lands on target/release/tape-migrate.
migrate:
	cargo build --release -p tape-migrate --features rocks

# RocksDB sits outside the default build and the workspace, so nothing else
# compiles or tests it. store-rocks is its own workspace and builds RocksDB a
# second time, into store/store-rocks/target.
rocks-check:
	cargo test --manifest-path store/store-rocks/Cargo.toml --features metrics
	cargo test -p tape-store --features rocks
	cargo test -p tape-migrate --features rocks
	cargo test -p tape-node --features "metrics rocks" --lib core::startup

# A browser package outside this repository is built from tape-privacy, and
# nothing else here compiles the crate for wasm. getrandom 0.3 takes its
# browser backend from the cfg flag as well as from the feature.
privacy-check:
	RUSTFLAGS='--cfg getrandom_backend="wasm_js"' cargo build -p tape-privacy --features wasm-js --target wasm32-unknown-unknown

explorer:
	cargo test -p tape-explorer-api
	cargo test -p tapedrive-explorer --features server

# The live explorer's two builds, and the rule that its browser build never
# pulls in the chain, SDK, or SQLite stack.
EXPLORER_WEB := -p tapedrive-explorer --no-default-features --features web --target wasm32-unknown-unknown
explorer-check:
	cargo check -p tapedrive-explorer --features server
	cargo check $(EXPLORER_WEB)
	@if cargo tree $(EXPLORER_WEB) -e normal --prefix none | grep -E '^(tape-core|tape-crypto|tape-protocol|tape-sdk|rusqlite|solana-)'; then \
		echo "the explorer's browser build pulls in the crates above"; exit 1; \
	fi
	@echo "the explorer's browser build is clear of the chain, SDK, and SQLite stack"

# The live explorer and its browser app, rebuilt on change. Needs dioxus-cli
# 0.7.9 (`dx`). Defaults EXPLORER_RPC/EXPLORER_DB to the local cache + sqlite.
explorer-dev:
	cd explorer && EXPLORER_DB="$(EXPLORER_DB)" EXPLORER_RPC="$(EXPLORER_RPC)" \
		dx serve --fullstack --package tapedrive-explorer

cache:
	cargo build --release -p rpc-cache --bin rpc-cache

localnet:
	cargo build --release -p tape-e2e-localnet --bin localnet

reset:
	$(MAKE) -C $(PROGRAMS_DIR) reset-ledger
	rm -rf $(LOCALNET_DATA_DIR)

run-solana:
	$(MAKE) -C $(PROGRAMS_DIR) local

run-localnet:
	cargo build --release -p tape-node --features metrics
	cargo run --release -p tape-e2e-localnet --bin localnet -- \
		--node-binary $(LOCALNET_NODE_BINARY) \
		$(foreach pair,$(LOCALNET_NODE_BINARY_FOR),--node-binary-for $(pair)) \
		--rpc-url $(LOCALNET_RPC_URL) \
		--api-port $(LOCALNET_API_PORT) \
		--init-nodes $(LOCALNET_NODES)

run-localnet-samply:
	CARGO_PROFILE_RELEASE_DEBUG=true cargo build --release -p tape-e2e-localnet --bin localnet
	CARGO_PROFILE_RELEASE_DEBUG=true cargo build --release -p tape-node --features metrics
	samply record ./target/release/localnet \
		--node-binary $(LOCALNET_NODE_BINARY) \
		--rpc-url $(LOCALNET_RPC_URL) \
		--api-port $(LOCALNET_API_PORT) \
		--init-nodes $(LOCALNET_NODES)

run-localnet-upload-file:
	cargo run --release -p tape-e2e-localnet --bin upload-file -- \
		--rpc-url $(LOCALNET_RPC_URL) \
		--admin-keypair $(LOCALNET_ADMIN_KEYPAIR) \
		--size-bytes $(LOCALNET_FILE_SIZE_BYTES) \
		--epochs $(LOCALNET_UPLOAD_EPOCHS)

# Read-through cache in front of the local validator. Start it after the
# validator (and before the explorer) so it tails and retains blocks the
# validator will later prune. CACHE_* override the bind/upstream/api-key.
run-cache:
	cargo build --release -p rpc-cache --bin rpc-cache
	CACHE_BIND="$(CACHE_BIND)" CACHE_UPSTREAM="$(CACHE_UPSTREAM)" CACHE_API_KEY="$(CACHE_API_KEY)" CACHE_STORE="$(CACHE_STORE)" \
		cargo run --release -p rpc-cache --bin rpc-cache -- --config $(CACHE_CONFIG)

# Serve the explorer through the rpc-cache (see EXPLORER_RPC above). Built with
# `dx` so the server binary sits next to its hashed `public/` WASM + asset bundle.
run-explorer:
	cd explorer && dx build --package tapedrive-explorer --fullstack --release --debug-symbols false
	./target/dx/tapedrive-explorer/release/web/server serve \
		--bind $(EXPLORER_BIND) \
		--db $(EXPLORER_DB) \
		--rpc $(EXPLORER_RPC)

run-devnet:
	cargo run --release -p tape-e2e-devnet --bin devnet

# Release optimizations + full DWARF debug info so tapedbg can resolve source
# breakpoints and read locals. Uses the `debug-release` profile defined in
# Cargo.toml (separate target dir, won't clobber normal release builds). Once
# the TUI is up, grab the PID with `pgrep -x devnet` and attach from another
# shell: `tapedbg attach --pid <pid>`. See tapedbg/CLAUDE.md for the workflow.
run-devnet-debug:
	cargo run --profile debug-release -p tape-e2e-devnet --bin devnet

run-devnet-samply:
	CARGO_PROFILE_RELEASE_DEBUG=true cargo build --release -p tape-e2e-devnet --bin devnet
	samply record ./target/release/devnet

# ---------------------------------------------------------------------------
# Remote localnet deployment tooling
# ---------------------------------------------------------------------------

admin:
	cargo build --release -p tape-admin

network:
	cargo build --release -p tape-network

ctl:
	cargo build --release -p tape-ctl

tape:
	cargo build --release -p tape

# Build the deploy binaries for x86_64 Linux. Native on Linux; on macOS they
# build in a linux container, since vendored openssl chokes under a
# host cross-compiler. Artifacts land where the deploy tooling and ansible
# trees expect them: target/x86_64-unknown-linux-gnu/release/.
LINUX_TRIPLE := x86_64-unknown-linux-gnu

ifeq ($(UNAME_S),Linux)
# $(call linux-cargo,workspace-dir,cargo-args,bin-name[,artifact-name])
# A build with an artifact name of its own gets a target directory of its own,
# so it never lands on the artifact another build left under the bin name.
define linux-cargo
cd $(1) && cargo build --release --target $(LINUX_TRIPLE) $(if $(4),--target-dir target/linux) $(2)
@mkdir -p $(1)/target/$(LINUX_TRIPLE)/release
$(if $(4),cp $(1)/target/linux/$(LINUX_TRIPLE)/release/$(3) $(1)/target/$(LINUX_TRIPLE)/release/$(4))
@echo "binary: $(1)/target/$(LINUX_TRIPLE)/release/$(or $(4),$(3))"
endef
else
# Compile in a native-arch container so rustc doesn't segfault under amd64
# emulation, then cross-compile to x86_64 from there. Pin the platform: some
# docker backends otherwise grab the amd64 image on arm hosts. The registry
# volume and target/linux caches keep repeat builds cheap; the trailing cp
# stashes the artifact on the path the deploy tooling reads.
DOCKER_PLATFORM := linux/$(shell uname -m | sed 's/x86_64/amd64/')
# $(call linux-cargo,workspace-dir,cargo-args,bin-name[,artifact-name])
define linux-cargo
docker build -q --platform $(DOCKER_PLATFORM) -t tape-linux-builder -f deploy/Dockerfile.linux-builder deploy
docker run --rm --platform $(DOCKER_PLATFORM) \
	-v $(CURDIR):/src -w /src/$(1) \
	-v tape-cargo-registry:/usr/local/cargo/registry \
	-v $(HOME)/.cargo/git:/usr/local/cargo/git \
	-e CARGO_TARGET_DIR=/src/$(1)/target/linux \
	-e CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc \
	-e CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc \
	-e CXX_x86_64_unknown_linux_gnu=x86_64-linux-gnu-g++ \
	tape-linux-builder \
	cargo build --release --target $(LINUX_TRIPLE) $(2)
@mkdir -p $(1)/target/$(LINUX_TRIPLE)/release
cp $(1)/target/linux/$(LINUX_TRIPLE)/release/$(3) $(1)/target/$(LINUX_TRIPLE)/release/$(or $(4),$(3))
@echo "binary: $(1)/target/$(LINUX_TRIPLE)/release/$(or $(4),$(3))"
endef
endif

node-linux:
	$(call linux-cargo,.,--features metrics -p tape-node,tape-node)

ctl-linux:
	$(call linux-cargo,.,-p tape-ctl,tape-ctl)

# The RocksDB node, under a name of its own. The ansible trees deploy
# tape-node from this directory, and this build leaves that file alone.
node-rocks-linux:
	$(call linux-cargo,.,--features "metrics rocks" -p tape-node,tape-node,tape-node-rocks)

# The offline store migration tool, which only builds on RocksDB
migrate-linux:
	$(call linux-cargo,.,--features rocks -p tape-migrate,tape-migrate)

tape-linux:
	$(call linux-cargo,.,-p tape,tape)

cache-linux:
	$(call linux-cargo,.,-p rpc-cache,rpc-cache)

# The deployed gateway runs on RocksDB
gateway-linux:
	$(call linux-cargo,.,--features "metrics rocks" -p tape-gateway,tape-gateway)

# The live explorer for x86_64 Linux: its server and browser app, built
# together by dx, mirroring dashboard-linux. The server and its public/ land
# together in target/x86_64-unknown-linux-gnu/release/explorer/, where
# `tape-network explorer deploy` reads them.
EXPLORER_DX := dx build --package tapedrive-explorer --fullstack --release --debug-symbols false \
	@server --platform server --package tapedrive-explorer --release --debug-symbols false --target $(LINUX_TRIPLE)
EXPLORER_OUT := target/$(LINUX_TRIPLE)/release/explorer
ifeq ($(UNAME_S),Linux)
explorer-linux:
	cd explorer && $(EXPLORER_DX)
	rm -rf $(EXPLORER_OUT) && mkdir -p $(EXPLORER_OUT)
	cp -R target/dx/tapedrive-explorer/release/web/. $(EXPLORER_OUT)/
	@echo "explorer: $(EXPLORER_OUT)"
else
explorer-linux:
	docker build -q --platform $(DOCKER_PLATFORM) -t tape-dashboard-builder -f deploy/Dockerfile.dashboard-builder deploy
	docker run --rm --platform $(DOCKER_PLATFORM) \
		-v $(CURDIR):/src -w /src/explorer \
		-v tape-cargo-registry:/usr/local/cargo/registry \
		-v $(HOME)/.cargo/git:/usr/local/cargo/git \
		-e CARGO_TARGET_DIR=/src/target/linux \
		-e CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc \
		-e CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc \
		-e CXX_x86_64_unknown_linux_gnu=x86_64-linux-gnu-g++ \
		tape-dashboard-builder \
		$(EXPLORER_DX)
	rm -rf $(EXPLORER_OUT) && mkdir -p $(EXPLORER_OUT)
	cp -R target/linux/dx/tapedrive-explorer/release/web/. $(EXPLORER_OUT)/
	@echo "explorer: $(EXPLORER_OUT)"
endif

# The live dashboard for x86_64 Linux: its server and browser app, built
# together by dx, since dx writes the hashed asset names into the server after
# linking. The server and its public/ land together in
# target/x86_64-unknown-linux-gnu/release/dashboard/, where
# `tape-network dashboard deploy` reads them. The `@server` half repeats the
# shared flags and names its platform: dx takes nothing else from them, and
# without `--platform server` it builds the browser app for Linux. On macOS dx
# runs in a linux container that has it (deploy/Dockerfile.dashboard-builder).
DASHBOARD_DX := dx build --package tapedrive-dashboard --fullstack --release --debug-symbols false \
	@server --platform server --package tapedrive-dashboard --release --debug-symbols false --target $(LINUX_TRIPLE)
DASHBOARD_OUT := target/$(LINUX_TRIPLE)/release/dashboard
ifeq ($(UNAME_S),Linux)
dashboard-linux:
	cd dashboard && $(DASHBOARD_DX)
	rm -rf $(DASHBOARD_OUT) && mkdir -p $(DASHBOARD_OUT)
	cp -R target/dx/tapedrive-dashboard/release/web/. $(DASHBOARD_OUT)/
	@echo "dashboard: $(DASHBOARD_OUT)"
else
dashboard-linux:
	docker build -q --platform $(DOCKER_PLATFORM) -t tape-dashboard-builder -f deploy/Dockerfile.dashboard-builder deploy
	docker run --rm --platform $(DOCKER_PLATFORM) \
		-v $(CURDIR):/src -w /src/dashboard \
		-v tape-cargo-registry:/usr/local/cargo/registry \
		-v $(HOME)/.cargo/git:/usr/local/cargo/git \
		-e CARGO_TARGET_DIR=/src/target/linux \
		-e CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc \
		-e CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc \
		-e CXX_x86_64_unknown_linux_gnu=x86_64-linux-gnu-g++ \
		tape-dashboard-builder \
		$(DASHBOARD_DX)
	rm -rf $(DASHBOARD_OUT) && mkdir -p $(DASHBOARD_OUT)
	cp -R target/linux/dx/tapedrive-dashboard/release/web/. $(DASHBOARD_OUT)/
	@echo "dashboard: $(DASHBOARD_OUT)"
endif

# The live dashboard's two builds, and the rule that its browser build never
# pulls in the signing stack (REALTIME.md in the dashboard design repository)
DASHBOARD_WEB := -p tapedrive-dashboard --no-default-features --features web --target wasm32-unknown-unknown
dashboard-check:
	cargo check -p tapedrive-dashboard --features server
	cargo check $(DASHBOARD_WEB)
	@if cargo tree $(DASHBOARD_WEB) -e normal --prefix none | grep -E '^(tape-core|tape-crypto|tape-protocol|solana-)'; then \
		echo "the dashboard's browser build pulls in the crates above"; exit 1; \
	fi
	@echo "the dashboard's browser build is clear of the signing stack"

# The live dashboard and its browser app, rebuilt on change. Needs dioxus-cli
# 0.7.9 (`dx`) and DASHBOARD_RPC set.
dashboard-dev:
	cd dashboard && dx serve --fullstack --package tapedrive-dashboard

moderation-linux:
	$(call linux-cargo,.,-p tape-moderation,tape-moderation)

linux-binaries: node-rocks-linux ctl-linux cache-linux gateway-linux explorer-linux dashboard-linux moderation-linux

# Timed S3 upload plus read-after-write against a live gateway: PUT, wait for
# the gateway to serve the uploaded version (etag match), GET it back and
# verify the bytes. Requires S3_ENDPOINT, S3_BUCKET, S3_ACCESS_KEY and
# S3_SECRET_KEY in the environment. SIZE_MB defaults to 100; OBJECT_KEY
# defaults to a unique per-run name so repeat runs never overwrite.
s3-bench:
	$(eval BENCH_KEY := $(or $(OBJECT_KEY),bench/upload-$(or $(SIZE_MB),100)mb-$(shell date +%s).bin))
	@mkdir -p target/s3-bench
	@dd if=/dev/urandom of=target/s3-bench/payload.bin bs=1048576 count=$(or $(SIZE_MB),100) 2>/dev/null
	@echo "object: $(BENCH_KEY) ($(or $(SIZE_MB),100) MiB)"
	@curl -sS -D target/s3-bench/put-headers.txt -o target/s3-bench/put-body.txt \
		-w "put: HTTP %{http_code} in %{time_total}s (%{speed_upload} bytes/s)\n" \
		-T target/s3-bench/payload.bin --aws-sigv4 "aws:amz:us-east-1:s3" \
		--user "$(S3_ACCESS_KEY):$(S3_SECRET_KEY)" \
		"$(S3_ENDPOINT)/$(S3_BUCKET)/$(BENCH_KEY)"
	@want=$$(grep -i '^etag' target/s3-bench/put-headers.txt | tr -d '\r' | cut -d' ' -f2); \
	echo "put etag: $$want"; \
	start=$$(date +%s); \
	while :; do \
		got=$$(curl -sfI "$(S3_ENDPOINT)/$(S3_BUCKET)/$(BENCH_KEY)" | tr -d '\r' | grep -i '^etag' | cut -d' ' -f2); \
		if [ "$$got" = "$$want" ]; then break; fi; \
		if [ $$(( $$(date +%s) - start )) -ge 300 ]; then \
			echo "servable: timed out after 300s (serving $$got, want $$want)" >&2; exit 1; fi; \
		sleep 1; \
	done; \
	echo "uploaded version servable after $$(( $$(date +%s) - start ))s"
	@curl -sS -o target/s3-bench/readback.bin \
		-w "get: HTTP %{http_code} in %{time_total}s (%{speed_download} bytes/s, first byte %{time_starttransfer}s)\n" \
		"$(S3_ENDPOINT)/$(S3_BUCKET)/$(BENCH_KEY)"
	@if cmp -s target/s3-bench/payload.bin target/s3-bench/readback.bin; \
		then echo "verify: read-back matches upload"; \
		else echo "verify: MISMATCH" >&2; exit 1; fi

deploy-tools: programs admin network ctl tape linux-binaries

public-manifests:
	python3 scripts/sync-public-manifests.py

public-manifests-check:
	python3 scripts/sync-public-manifests.py --check

install:
	cargo install --locked --force --features metrics --path network/node
	cargo install --locked --force --path cli/ctl
	cargo install --locked --force --path tools/tape-admin
	cargo install --locked --force --path tools/tape-network
	cargo install --locked --force --path cli/tape

uninstall:
	cargo uninstall tape-node
	cargo uninstall tape-ctl
	cargo uninstall tape-admin
	cargo uninstall tape-network
	cargo uninstall tape
