GO ?= go
GOMAXPROCS ?= 3
GOCACHE ?= $(CURDIR)/.cache/go-build
PYTHON ?= python3
# Tool versions. CI pins the same versions (.github/workflows); bump together.
GOVULNCHECK_VERSION ?= v1.9.0
GOLANGCI_LINT_VERSION ?= v2.15.0
ACTIONLINT_VERSION ?= v1.7.12
ZIZMOR_VERSION ?= 1.32.0
FUZZTIME ?= 30s
# TLA+ tools that model-check spec/ (a release, not the rolling nightly).
TLA_VERSION ?= 1.7.4
TLA_SHA256 ?= 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
TLA_JAR ?= $(CURDIR)/.cache/tla/tla2tools-$(TLA_VERSION).jar
JAVA ?= java
# Quint models in specs/: Quint itself is pinned by specs/package-lock.json;
# Apalache (which also provides the TLC that Quint runs) is a release checked
# by its SHA-256 digest. Needs Node.js 20+ and Java 17+.
APALACHE_VERSION ?= 0.62.4
APALACHE_SHA256 ?= 8ac8488422c30d552735bae11b92a2d014d8e02e8608702acc08f9a2d8a9abb2
QUINT_HOME ?= $(CURDIR)/.cache/quint
# Model-based tests, the simulation and trace validation of the object life
# cycle (spec/lean/Lifecycle, docs/verification.md). A failed run keeps its
# trace under VERIFY_ARTIFACTS.
LEAN_DIR = spec/lean
LIFECYCLE = $(LEAN_DIR)/.lake/build/bin/lifecycle
MBT_SEED ?= 24301
MBT_TRACES ?= 60
MBT_STEPS ?= 40
MBT_REPLACE_STEPS ?= 60
# The instances with multipart uploads: every attempt of a replayed trace
# uploads about 6 MB, so they are sampled a third as often.
MBT_MULTIPART_TRACES ?= $(shell expr $(MBT_TRACES) / 3)
# The replay of the sampled traces. With MBT_TRACES=1000 it replays about
# 8,700 traces, which took 19 minutes on a 4-core machine: more than the
# default timeout of go test (10 minutes).
MBT_TIMEOUT ?= 60m
DST_SEEDS ?= 400
DST_BASE ?= 1
DST_STEPS ?= 60
DST_TIMEOUT ?= 120m
TV_SEEDS ?= 3
# Mutants that `make test-mutation` builds and tests at the same time.
MUTATION_JOBS ?= 2
QUINT_JOBS ?= 2
# The tests of the archiver lease need a PostgreSQL database: this runs a
# command with VMTIER_TEST_POSTGRES_DSN, and starts a temporary server when
# the variable is not set.
WITH_POSTGRES = $(PYTHON) scripts/with_postgres.py --
# Specular (docs/specular.md): the pinned release on PyPI, checked by the
# SHA-256 digest of its wheel (tag v1.7.1, commit c13474a3c2bc). The
# installation and the work files of the targets without AI stay under
# SPECULAR_HOME. Specular refuses to keep its runs inside the checkout: they
# and the persistent baseline of `make specular-baseline` go to SPECULAR_STATE.
SPECULAR_VERSION ?= 1.7.1
SPECULAR_SHA256 ?= 391d246391417bd9e387ef87a2765bcb2ed050ddeef1eff10f1964db558707f5
SPECULAR_HOME ?= $(CURDIR)/.cache/specular
SPECULAR_STATE ?= $(abspath $(CURDIR)/../vmtier-specular)
# Seeds of the simulation that `make specular-traces` records.
SPECULAR_SEEDS ?= 3
SPECULAR = $(PYTHON) scripts/specular.py --home "$(SPECULAR_HOME)" --state "$(SPECULAR_STATE)" \
	--version $(SPECULAR_VERSION) --sha256 $(SPECULAR_SHA256) --java $(JAVA) --jar $(TLA_JAR) \
	--tla-version $(TLA_VERSION) --tla-sha256 $(TLA_SHA256)
# The commands that start coding agents run only with SPECULAR_AI=1;
# SPECULAR_DRY_RUN=1 shows Specular's plan and starts none.
SPECULAR_AI_FLAGS = $(if $(SPECULAR_AI),--ai) $(if $(SPECULAR_DRY_RUN),--dry-run)
# An absolute path: go test runs in the package directory.
VERIFY_ARTIFACTS ?= $(CURDIR)/.cache/verify
override VERIFY_ARTIFACTS := $(abspath $(VERIFY_ARTIFACTS))
BENCHTIME ?= 1s
BENCH_COUNT ?= 6
# Build go-run tools with this module's toolchain (go.mod), not the one of the
# tool's own go.mod: golangci-lint built with an older Go refuses this module.
GO_TOOLCHAIN = $(shell $(GO) env GOVERSION)
GOLANGCI_LINT ?= GOTOOLCHAIN=$(GO_TOOLCHAIN) $(GO) run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
# uvx or pipx (preinstalled on GitHub-hosted runners) runs the pinned zizmor.
ZIZMOR ?= $(if $(shell command -v uvx 2>/dev/null),uvx zizmor@$(ZIZMOR_VERSION),pipx run zizmor==$(ZIZMOR_VERSION))
export GOMAXPROCS GOCACHE
.PHONY: bootstrap build ingress-gate test race vet stock vulncheck release-snapshot
.PHONY: check lint fmt lint-actions test-race test-scripts test-fuzz test-integration test-tla test-lean test-quint bench vuln
.PHONY: specular-doctor specular-install specular-model specular-traces specular-byom specular-run specular-baseline specular-diff specular-results
.PHONY: test-specular test-specular-traces test-specular-mutants
.PHONY: properties test-properties lifecycle-witnesses test-mbt test-dst test-trace-validation test-mutation test-lifecycle verify verify-traces verify-deep
bootstrap:
	GO_BIN="$(GO)" ./scripts/bootstrap.sh
build:
	$(GO) build -mod=vendor -p $(GOMAXPROCS) -o .bin/vmtier ./cmd/vmtier
ingress-gate:
	$(GO) build -mod=vendor -p $(GOMAXPROCS) -o .bin/lateness-gate ./examples/ingress/lateness-gate
test:
	$(GO) test -mod=vendor -p $(GOMAXPROCS) ./...
race:
	$(GO) test -race -mod=vendor -p $(GOMAXPROCS) ./...
vet:
	$(GO) vet -mod=vendor -p $(GOMAXPROCS) ./...
stock:
	GO_BIN="$(GO)" ./scripts/build-vm.sh
vulncheck:
	GOTOOLCHAIN=$(GO_TOOLCHAIN) $(GO) run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...
# Static linux/amd64 archive of HEAD from the pinned builder; requires Docker.
release-snapshot:
	rm -rf dist
	$(PYTHON) scripts/release.py build --output dist
	$(PYTHON) scripts/release.py smoke dist
# Local pre-PR gate after bootstrap: the checks of the required CI path that
# need no database, Docker, stock VM binaries or network services.
check: lint lint-actions test-race test-scripts test-properties
# golangci-lint (.golangci.yml, reads vendor/) and go.mod/go.sum tidiness.
lint:
	$(GOLANGCI_LINT) run
	$(GO) mod tidy -diff
fmt:
	$(GOLANGCI_LINT) fmt
# Workflow syntax (actionlint) and security (zizmor; online audits with GH_TOKEN).
lint-actions:
	GOTOOLCHAIN=$(GO_TOOLCHAIN) $(GO) run github.com/rhysd/actionlint/cmd/actionlint@$(ACTIONLINT_VERSION)
	$(ZIZMOR) $(if $(GH_TOKEN),,--offline) .
test-race: race
# Standard-library unit tests of the Python harnesses and release tooling.
test-scripts:
	$(PYTHON) -m unittest discover -s scripts -p 'test_*.py'
# Every Go fuzz target for FUZZTIME each; crashers are saved under testdata/fuzz.
test-fuzz:
	@set -e; for pkg in $$($(GO) list -mod=vendor ./...); do \
		targets=$$($(GO) test -mod=vendor -list '^Fuzz' $$pkg); \
		for f in $$(printf '%s\n' "$$targets" | grep '^Fuzz'); do \
			echo "== $$pkg $$f"; \
			$(GO) test -mod=vendor -run='^$$' -fuzz="^$$f\$$" -fuzztime=$(FUZZTIME) -parallel=$(GOMAXPROCS) $$pkg; \
		done; \
	done
# TLC over the publication model in spec/: every configuration must end as its
# first line expects. Needs Java 11 or later; downloads the pinned jar once.
test-tla:
	$(PYTHON) scripts/tlc.py --java $(JAVA) --jar $(TLA_JAR) --version $(TLA_VERSION) --sha256 $(TLA_SHA256) spec/VmtierPublication.tla
# Quint models of the read path and shared resources in specs/: type checks,
# simulation, Apalache (bounded) and TLC (exhaustive), each check ending as
# specs/checks.json expects. QUINT_SPEC runs the checks of one .qnt file,
# QUINT_ONLY those of matching modules. QUINT_SHARD=I/N distributes checks
# round-robin across N runners. QUINT_JOBS checks run at the same
# time: most of a small check is the start of Quint and of the Java machine.
test-quint:
	$(PYTHON) scripts/quint.py specs/checks.json --java $(JAVA) --quint-home $(QUINT_HOME) \
		--apalache-version $(APALACHE_VERSION) --apalache-sha256 $(APALACHE_SHA256) \
		--jobs $(QUINT_JOBS) $(if $(QUINT_SPEC),--spec $(QUINT_SPEC)) $(if $(QUINT_ONLY),--only $(QUINT_ONLY)) \
		$(if $(QUINT_SHARD),--shard $(QUINT_SHARD))
# The property registry: every formal statement, code symbol, test and
# mutant that specs/properties.json names exists, and docs/properties.md is
# its rendering. `make properties` writes that page.
test-properties:
	$(PYTHON) scripts/properties.py check
properties:
	$(PYTHON) scripts/properties.py render
# Model-based test: sample MBT_TRACES executions of each instance of the Lean
# model of the object life cycle (spec/lean/Lifecycle) with MBT_SEED and
# replay them, and the kept traces in testdata, against the code. The
# instances with compaction and backfill are sampled with weights that favor
# the calls that succeed and with MBT_REPLACE_STEPS steps: a compaction needs
# about thirty of them, which the uniform choice (--uniform) does not reach.
# The instances with the archiver lease are sampled in the same way and
# replayed on a PostgreSQL catalog (WITH_POSTGRES). The instances with
# multipart uploads are sampled in the same way, MBT_MULTIPART_TRACES times
# each, and replayed on the S3 endpoint of internal/simtest. Needs elan.
test-mbt:
	rm -rf "$(VERIFY_ARTIFACTS)/mbt-traces"
	cd $(LEAN_DIR) && lake build lifecycle
	$(LIFECYCLE) generate lifecycle_impl lifecycle_two_archivers lifecycle_batch_one --uniform \
		--seed $(MBT_SEED) --traces $(MBT_TRACES) --steps $(MBT_STEPS) --out "$(VERIFY_ARTIFACTS)/mbt-traces"
	$(LIFECYCLE) generate lifecycle_compact lifecycle_compact_resume lifecycle_backfill lifecycle_replace lifecycle_lease lifecycle_lease_compact \
		--seed $(MBT_SEED) --traces $(MBT_TRACES) --steps $(MBT_REPLACE_STEPS) --out "$(VERIFY_ARTIFACTS)/mbt-traces"
	$(LIFECYCLE) generate lifecycle_multipart lifecycle_multipart_compact \
		--seed $(MBT_SEED) --traces $(MBT_MULTIPART_TRACES) --steps $(MBT_REPLACE_STEPS) --out "$(VERIFY_ARTIFACTS)/mbt-traces"
	VMTIER_MBT_TRACES="$(VERIFY_ARTIFACTS)/mbt-traces" VMTIER_VERIFY_ARTIFACTS="$(VERIFY_ARTIFACTS)/failures" \
		$(WITH_POSTGRES) $(GO) test -mod=vendor -count=1 -timeout $(MBT_TIMEOUT) -run '^TestLifecycleTraces$$' ./internal/archive
# The kept traces of testdata: writes one for every witness of the life-cycle
# model in specs/checks.json that has none, and checks them all. After a change
# of the model, delete the traces that the check refuses and run it again.
lifecycle-witnesses:
	cd $(LEAN_DIR) && lake build lifecycle
	$(LIFECYCLE) witnesses specs/checks.json internal/archive/testdata/lifecycle --write
# Deterministic simulation: DST_SEEDS seeds from DST_BASE, DST_STEPS steps
# each, a twentieth as many seeds on the S3 endpoint with multipart uploads
# (TestLifecycleSimulationMultipart), a quarter as many on a PostgreSQL
# catalog with the archiver lease (TestLifecycleSimulationLease), and the
# check that a seed gives the same run twice. One seed:
# VMTIER_DST_SEED=n go test ./internal/archive -run 'TestLifecycleSimulation$'.
test-dst:
	VMTIER_DST_SEEDS=$(DST_SEEDS) VMTIER_DST_BASE=$(DST_BASE) VMTIER_DST_STEPS=$(DST_STEPS) \
		VMTIER_VERIFY_ARTIFACTS="$(VERIFY_ARTIFACTS)/failures" \
		$(WITH_POSTGRES) $(GO) test -mod=vendor -count=1 -timeout $(DST_TIMEOUT) -run '^TestLifecycleSimulation' ./internal/archive
# Trace validation: record the simulated runs of TV_SEEDS seeds of the code
# (two for each seed, one run with multipart uploads for every twenty seeds
# and one with the archiver lease for every four, at least one of each)
# and replay each with the step function of the Lean model. Needs elan.
test-trace-validation:
	rm -rf "$(VERIFY_ARTIFACTS)/dst-traces"
	cd $(LEAN_DIR) && lake build lifecycle
	VMTIER_DST_SEEDS=$(TV_SEEDS) VMTIER_DST_BASE=$(DST_BASE) VMTIER_DST_STEPS=$(DST_STEPS) VMTIER_DST_TRACES="$(VERIFY_ARTIFACTS)/dst-traces" \
		VMTIER_VERIFY_ARTIFACTS="$(VERIFY_ARTIFACTS)/failures" \
		$(WITH_POSTGRES) $(GO) test -mod=vendor -count=1 -run '^TestLifecycleSimulation(Multipart|Lease)?$$' ./internal/archive
	$(LIFECYCLE) replay "$(VERIFY_ARTIFACTS)"/dst-traces/*.json
# Mutation testing: every defect in specs/mutants.json must make a suite
# fail with a report that names the expected property. MUTATION_SHARD=I/N
# selects every Nth mutant starting at I. Each shard runs all baselines.
test-mutation:
	$(WITH_POSTGRES) $(PYTHON) scripts/mutate.py --go $(GO) --jobs $(MUTATION_JOBS) --report "$(VERIFY_ARTIFACTS)/mutation.json" \
		$(if $(MUTATION_SHARD),--shard $(MUTATION_SHARD))
# The finite checks of the life-cycle model (specs/checks.json): a search of
# every reachable state of each instance, the variants that must fail and the
# situations that must be reachable; the kept traces; and damaged traces, which
# the replay must refuse. LIFECYCLE_SHARD=I/N takes every Nth instance from I.
# The proofs for every size are in `make test-lean`. Needs elan.
test-lifecycle:
	cd $(LEAN_DIR) && lake build lifecycle
	$(LIFECYCLE) witnesses specs/checks.json internal/archive/testdata/lifecycle
	$(LIFECYCLE) controls internal/archive/testdata/lifecycle
	$(LIFECYCLE) check specs/checks.json $(if $(LIFECYCLE_SHARD),--shard $(LIFECYCLE_SHARD))
# The verification of the object life cycle that a pull request must pass,
# beyond `make check`: the registry, fresh model traces, trace validation and
# the mutants. `verify-deep` is the scheduled run with many seeds.
verify: verify-traces test-mutation
verify-traces: test-properties test-mbt test-trace-validation
verify-deep:
	$(MAKE) test-mbt MBT_TRACES=1000
	$(MAKE) test-dst DST_SEEDS=5000 DST_STEPS=120
	$(MAKE) test-trace-validation TV_SEEDS=20
	$(MAKE) test-mutation
# Specular and the trace validation against the TLA+ model
# (docs/specular.md). None of the targets down to specular-byom uses an AI
# or costs anything.
# What is installed, and what each kind of command needs.
specular-doctor:
	$(SPECULAR) doctor
# The pinned Specular release, into SPECULAR_HOME. SPECULAR_TOOLS=1 also
# prepares Specular's own tools (Maven, network); no agent is contacted.
specular-install:
	$(SPECULAR) install $(if $(SPECULAR_TOOLS),--tools)
# TLC over the derived module spec/specular/VmtierPublicationImpl.tla: every
# configuration must end as its first line expects. Needs Java 11 or later.
specular-model:
	$(SPECULAR) model
# The check that needs Java only: the derived module, then every kept trace
# of testdata against spec/VmtierPublication.tla (each must be accepted),
# then the same traces with a defect written into them (each must be
# rejected).
test-specular: specular-model
	$(SPECULAR) check internal/archive/testdata/lifecycle --report "$(VERIFY_ARTIFACTS)/specular-kept.json"
	$(SPECULAR) controls internal/archive/testdata/lifecycle
# Record SPECULAR_SEEDS seeds of the simulated runs of the code, as
# `make test-trace-validation` does (Go, and PostgreSQL for the lease).
specular-traces:
	rm -rf "$(VERIFY_ARTIFACTS)/specular-traces"
	VMTIER_DST_SEEDS=$(SPECULAR_SEEDS) VMTIER_DST_BASE=$(DST_BASE) VMTIER_DST_STEPS=$(DST_STEPS) \
		VMTIER_DST_TRACES="$(VERIFY_ARTIFACTS)/specular-traces" VMTIER_VERIFY_ARTIFACTS="$(VERIFY_ARTIFACTS)/failures" \
		$(WITH_POSTGRES) $(GO) test -mod=vendor -count=1 -run '^TestLifecycleSimulation(Multipart|Lease)?$$' ./internal/archive
# Trace validation against the TLA+ model: record runs of the code and ask
# TLC whether spec/VmtierPublication.tla has a behavior for each.
test-specular-traces: specular-traces
	$(SPECULAR) check "$(VERIFY_ARTIFACTS)/specular-traces" --report "$(VERIFY_ARTIFACTS)/specular-traces.json"
# The same check on the failing run of every deliberate defect of
# specs/mutants.json: each must get the verdict of spec/specular/mutants.json.
# MUTATION_SHARD=I/N selects every Nth mutant.
test-specular-mutants:
	$(WITH_POSTGRES) $(SPECULAR) mutants --go $(GO) --report "$(VERIFY_ARTIFACTS)/specular-mutants.json" \
		$(if $(MUTATION_SHARD),--shard $(MUTATION_SHARD))
# The directory that a Specular run takes as --byom: the canonical model,
# the derived modules, and the recorded runs of `make specular-traces` when
# there are any.
specular-byom:
	$(SPECULAR) byom $(wildcard $(VERIFY_ARTIFACTS)/specular-traces) internal/archive/testdata/lifecycle
# The targets below start coding agents (Specular with Claude Code): they
# need an agent login, can take hours and are billed. Each refuses to start
# without SPECULAR_AI=1. One run, a persistent baseline, and the check of
# the changes since the baseline.
specular-run: specular-byom
	$(SPECULAR) run $(SPECULAR_AI_FLAGS)
specular-baseline: specular-byom
	$(SPECULAR) baseline $(SPECULAR_AI_FLAGS)
specular-diff:
	$(SPECULAR) diff $(SPECULAR_AI_FLAGS)
# The reports of the last Specular run, and whether its copy of the model
# is weaker than the canonical one. No AI.
specular-results:
	$(SPECULAR) results
# Lean proofs in spec/lean: the timing contract, the groups of series and the
# object life cycle. A warning, `sorry` included, is a failure. `lake check`
# then replays every declaration through the kernel and refuses every axiom but
# propext, Classical.choice and Quot.sound. Its sandbox protects against a
# foreign project; this is our own. Needs elan on PATH, which installs the
# toolchain that spec/lean/lean-toolchain pins.
test-lean:
	cd $(LEAN_DIR) && lake build --wfail
	cd $(LEAN_DIR) && lake check --inadvisably-no-sandbox
# PostgreSQL repository and CLI tests, which skip without a database. They
# create and drop their own schemas in a disposable database.
test-integration:
	@test -n "$$VMTIER_TEST_POSTGRES_DSN" || { echo 'set VMTIER_TEST_POSTGRES_DSN to a disposable PostgreSQL database' >&2; exit 1; }
	$(GO) test -race -mod=vendor -p $(GOMAXPROCS) -count=1 ./cmd/vmtier ./internal/catalog
# Benchmarks in benchstat format, written to bench.txt.
bench:
	@$(GO) test -mod=vendor -p 1 -run='^$$' -bench=. -benchmem -benchtime=$(BENCHTIME) -count=$(BENCH_COUNT) ./... > bench.txt; \
		status=$$?; cat bench.txt; exit $$status
vuln: vulncheck
