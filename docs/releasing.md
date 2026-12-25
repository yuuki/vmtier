# Releases

A vmtier release is a static `linux/amd64` binary archive, plus a Debian and an
RPM package of the same binary, built from one tagged commit in a digest-pinned
container. Two independent builds have to match
byte for byte. The packaged binary then has to pass the stock-VM differential
suites, and the workflow publishes signed provenance and SBOM attestations. The
release workflow saves a **draft**; publishing it is a separate maintainer action.
[ADR 0005](adr/0005-release-artifacts.md) records why the pipeline is shaped
this way.

The first published release is the pre-release `v0.1.0-rc.3`. The CI
`release-check` job has reproduced the archive on GitHub-hosted runners, a
rebuild outside GitHub matched it byte for byte, and the tag runs passed every
gate; [release validation](release-validation.md) records the runs and
checksums. Each release's notes must state the support scope below.

## Support scope

| Area | Released artifact |
| --- | --- |
| Platform | Linux on x86-64 (`GOAMD64=v1`), statically linked against musl; no glibc version requirement |
| Packages | `.deb` and `.rpm` files of the same binary, which install `/usr/bin/vmtier` with no dependencies and no enabled service ([ADR 0022](adr/0022-linux-packages.md), [install a Linux package](getting-started.md#install-a-linux-package)) |
| VictoriaMetrics | OSS `v1.156.0-cluster`, commit `02bcbd7e56a1d341b31dfb74d96d631e8df323f7` only ([compatibility](compatibility.md)) |
| Runtime | `vmtier serve` with one SQLite owner, or with a PostgreSQL catalog, multiple Cold read gateways, and one leased archiver ([limits](limits.md), [HA deployment](ha-deployment.md)) |
| Evidence | Local differential, recovery, opt-in SQLite `24h` natural Hot retention, workload, catalog, and PostgreSQL HA reports in the [evidence index](evidence.md), hosted CI and reproducibility runs in [release validation](release-validation.md), plus the release run's `release-e2e-evidence` artifact |

Real Sakura Object Storage (#15) remains unqualified. Natural Hot retention
evidence (#16) covers single-owner SQLite with `-retentionPeriod=24h`, not
PostgreSQL HA or multi-week compaction. The
[bounded-lateness deployment](bounded-lateness.md) provides a tested loopback
reference for #17 ([validation](bounded-lateness-validation.md)), while production
network isolation, TLS, and client authentication remain operator
responsibilities. Until #15 closes with recorded evidence, tag releases as
pre-releases (`v0.1.0-rc.1`) and do not describe them as production-supported.

[Garbage collection](serve.md#garbage-collection) of objects from failed attempts
and [Cold retention](serve.md#cold-retention) are opt-in and off by default.
`catalog add-streams` [adds tenants or sources](serve.md#add-tenants-or-sources) to
a catalog. Unit, integration, TLA+, and Lean checks cover these three features,
but no stock-VM differential suite exercises them yet. The manual
[backfill](operations.md#manual-backfill) command is new after `v0.1.0-rc.4`.
Unit, integration, and TLA+ checks cover it, but no stock-VM differential suite
exercises it. HA, backfill, other VM
versions, and other platforms are outside the first-release scope. PostgreSQL
database HA and old-primary fencing remain operator responsibilities.

Releases after `v0.1.0-rc.4` use two-level commands
([ADR 0016](adr/0016-two-level-commands.md)): the one-level names of
`v0.1.0-rc.4` and earlier, such as `catalog-init` and `inspect`, no longer
exist, and deployment scripts must change to the
[replacements](commands.md#removed-names).

Releases after `v0.1.0-rc.4` do not contain the JSON v2 runtime
([ADR 0017](adr/0017-remove-json-v2.md)): the `legacy` commands, the catalog
types `local` and `http`, `catalog.url` and the import of a JSON v2 catalog no
longer exist. This is a breaking change, and the notes of the first such
release must say so. A JSON v2 catalog that `v0.1.0-rc.4` wrote is converted
with the `catalog-import` command of `v0.1.0-rc.4` and then upgraded, as the
[migration path](adr/0017-remove-json-v2.md#migration-path) describes.

Releases after `v0.1.0-rc.3` pin VictoriaMetrics `v1.156.0-cluster`.
`v0.1.0-rc.4` uses SQLite catalog schema 3 and PostgreSQL catalog schema 4,
which record object sizes in the object ledger
([ADR 0011](adr/0011-object-sizes-in-the-ledger.md)) and committed totals per
stream ([ADR 0012](adr/0012-stream-totals.md)). `v0.1.0-rc.5` to
`v0.1.0-rc.8` use SQLite catalog schema 5 and PostgreSQL catalog schema 6. Later
releases use schemas 6 and 7, which record the range of the metric names of each pack
([ADR 0039](adr/0039-archive-streams-with-millions-of-series.md)).
`v0.1.0-rc.3` pinned `v1.155.0-cluster` and used SQLite schema 2 and PostgreSQL
schema 3. A later release refuses the catalogs, backups, and packs that
`v0.1.0-rc.3` or an earlier release created, and `catalog upgrade` cannot convert
them: it keeps the catalog's VM pin and refuses another one. Keep the old
deployment and its objects, initialize a new catalog ID, and archive again into a
separate state directory and object prefix, as
[upgrading from v1.155.0-cluster](compatibility.md#upgrading-from-v11550-cluster)
describes. `catalog upgrade`
([SQLite](sqlite-catalog.md#upgrade-an-earlier-schema),
[PostgreSQL](postgres-catalog.md#configuration-and-lifecycle)) upgrades only an
older schema that already has the `v1.156.0-cluster` pin.

## Release contents

| Asset | Contents |
| --- | --- |
| `vmtier-VERSION-linux-amd64.tar.gz` | `vmtier`, `LICENSE`, `NOTICE`, `THIRD_PARTY_NOTICES.md`, `README.md` and its diagrams in `docs/images/`, `examples/serve-sakura.json`, `examples/serve-postgres.json`, `examples/systemd/vmtier.service` and `examples/systemd/vmtier.env`, `BUILD.json`, `sbom.cdx.json`, `go-version-m.txt`, and `licenses/` |
| `vmtier-VERSION-linux-amd64.build.json` | Build record: commit, `SOURCE_DATE_EPOCH`, builder digest, Alpine package versions, Go environment, exact build command, binary SHA-256, every linked module with its `go.sum` hash, SPDX license expression, notice files, and requirements, and the C libraries compiled into modules |
| `vmtier-VERSION-linux-amd64.cdx.json` | CycloneDX 1.6 SBOM of the binary: linked Go modules with their requirement graph, SQLite and zstd (with CPEs), the Go standard library, musl, and libgcc |
| `vmtier-VERSION-linux-amd64.deb` | Debian package: `/usr/bin/vmtier` (the archive's binary) and every other archive file below `/usr/share/doc/vmtier/`, at the same relative paths; no dependencies, scripts, or configuration |
| `vmtier-VERSION-linux-amd64.rpm` | RPM package with the same files as the `.deb` |
| `SHA256SUMS` | SHA-256 of the five files above |
| Attestations | SLSA build provenance for every file in `SHA256SUMS`, and an SBOM attestation for the archive and for each package, signed through Sigstore and stored by GitHub |

`licenses/` contains each linked module's license, notice, and patent files,
nested ones included (such as the BSD license of the zstd library in `gozstd`).
Notices that exist only in C source headers are reviewed into
`release/notices/` and shipped next to the module's files; for example, the
divsufsort and threading notices of the zstd code in `gozstd`. The archive also
has the Go distribution `LICENSE` and `PATENTS`, the Inferno notice of
`runtime/memmove_amd64.s`, and the musl `COPYRIGHT`.

The packages hold the same files as the archive, with one change of layout: the
binary is at `/usr/bin/vmtier`, and the other files are below
`/usr/share/doc/vmtier/` at the same relative paths. [ADR 0022](adr/0022-linux-packages.md)
records why the packages are built without a packaging tool and why they declare
no dependencies, scripts, or services.

[`release/licenses.json`](../release/licenses.json) holds the reviewed SPDX
expression and a digest of the license files of each linked module. The build
fails when a module is linked or dropped, or when its license files change, for
example on a version bump. It also fails when a C library or toolchain notice no
longer matches the reviewed version. The record covers what the build can
detect; header notices in a new C dependency still need manual review.

## Build inputs

| Input | Pin |
| --- | --- |
| Source | `git archive` of the tagged commit; every exported file must match its committed blob, so local git attributes or filters cannot alter it, and the build refuses uncommitted tracked changes |
| Builder | [`release/Dockerfile`](../release/Dockerfile): `golang:1.27.5-alpine3.24` pinned by digest, with `gcc` and `musl-dev` from Alpine |
| Go | 1.27.5, `GOTOOLCHAIN=local`; [`release/build.sh`](../release/build.sh) fails unless it equals the `go` directive in `go.mod` |
| Modules | `go.mod`/`go.sum`, fetched from the module proxy, rejected unless they match the committed `go.sum` hashes, re-hashed by `go mod verify`, then vendored |
| C toolchain | GCC, binutils, and musl versions are recorded in the build record; the builder refuses a musl version without a matching notice |
| Flags | `CGO_ENABLED=1`, tags `netgo,osusergo,musl`, `-trimpath -buildvcs=false`, `-ldflags "-s -w -X main.version=… -X main.commit=… -linkmode=external -extldflags=-static"` |
| Timestamps | `SOURCE_DATE_EPOCH` is the commit time; archive and package entries use it with fixed owners and modes, and gzip omits name and time |

`vmtier version` and the `vmtier_build_info` metric report the release version,
commit, and Go version. Development builds report the module version and VCS
revision that the Go toolchain stamps.

## Verify a release archive

Download all assets of one release into an empty directory, then:

```sh
sha256sum --check SHA256SUMS
gh attestation verify vmtier-VERSION-linux-amd64.tar.gz --repo yuuki/vmtier \
  --signer-workflow yuuki/vmtier/.github/workflows/release.yml \
  --source-ref refs/tags/VERSION --deny-self-hosted-runners
gh attestation verify vmtier-VERSION-linux-amd64.tar.gz --repo yuuki/vmtier \
  --signer-workflow yuuki/vmtier/.github/workflows/release.yml \
  --source-ref refs/tags/VERSION --deny-self-hosted-runners \
  --predicate-type https://cyclonedx.org/bom
tar -xzf vmtier-VERSION-linux-amd64.tar.gz
vmtier-VERSION-linux-amd64/vmtier version
```

To run the verified binary as a service, follow
[install a release archive](getting-started.md#install-a-release-archive).
Check the `.deb` and `.rpm` assets the same way, with their own file names. To
install a package instead, follow
[install a Linux package](getting-started.md#install-a-linux-package).

Pin the signer workflow and tag: `--repo` alone accepts an attestation made by
any workflow in the repository on any ref. A passing check shows that
`release.yml` at that tag signed these bytes. It does not show that the tag was
created under the repository's tag rules; that depends on the settings below.
`python3 scripts/release.py verify DIR` checks the directory by hashes and
requires exactly the five release files and `SHA256SUMS`, without running anything from it. To rebuild independently, check out the tag on Linux with Docker,
Python 3, and git, then compare against the downloaded directory:

```sh
git checkout VERSION
python3 scripts/release.py build --version VERSION --output /tmp/vmtier-rebuild
python3 scripts/release.py compare /path/to/downloaded /tmp/vmtier-rebuild
```

### Reproducibility limits

- The Dockerfile pins the base image by digest, but Alpine mirrors serve only the
  current package release in a branch. A later rebuild can resolve newer GCC,
  binutils, or musl packages. Compare `builder.packages` in both build records
  before you treat a mismatch as a source difference.
- Archive and package bytes also depend on the zlib that the packaging Python
  uses. If only one `.tar.gz`, `.deb`, or `.rpm` checksum differs, compare
  `binary.sha256` in the build records. The packages do not depend on the `dpkg`
  or `rpm` tools of the build machine; `smoke` uses those tools only to check them.
- Builds need network access to the Go module proxy and Alpine mirrors. Modules
  are not mirrored by this project. Behind a TLS-intercepting proxy, the builder
  needs the proxy's CA; [release validation](release-validation.md#independent-rebuild-in-another-environment)
  shows an equivalent builder image that still reproduced the hosted bytes.

## Maintainer procedure

1. Confirm that `main` passes the `test` and `security` workflows, including the
   `release-check` job that builds and compares two snapshots. Update
   `docs/evidence.md` and the support scope above if qualification changed.
2. If dependencies changed, review the new license files, update
   `release/licenses.json` and `THIRD_PARTY_NOTICES.md`, and run
   `make release-snapshot` locally.
3. Choose a SemVer tag. Tags with a hyphen (`v0.1.0-rc.1`) become GitHub
   pre-releases. To promote a candidate, tag the same commit with the final
   version; the workflow builds the pushed tag. Never move or reuse a tag that
   was published.
4. Tag the commit on `main` and push the tag:

   ```sh
   git tag -s v0.1.0-rc.1 -m "vmtier v0.1.0-rc.1"
   git push origin v0.1.0-rc.1
   ```

5. The [release workflow](../.github/workflows/release.yml) runs:

   | Job | Gate |
   | --- | --- |
   | `build (first)`, `build (second)` | Check that the tagged commit is on `main`, then build the archive and packages in the pinned builder on separate runners; the first also runs `go test` with release tags and static musl linking; both smoke-test them, with `dpkg` and `rpm` installed on the runner |
   | `reproducibility` | Hashes both builds, requires identical `SHA256SUMS`, and outputs the SHA-256 of that list before any later job runs test dependencies or the binary |
   | `qualify` | Installs the packaged binary as `.bin/vmtier`, scans it with `govulncheck -mode=binary`, and runs the workload smoke, `serve`, recovery, PostgreSQL HA, and SQLite-to-PostgreSQL migration suites against stock VM |
   | `verification` | After `reproducibility`: on the tagged commit, replays the kept traces of the object life-cycle model, runs the crash tests, 300 fresh traces per model instance and trace validation. It runs no model check ([ADR 0036](adr/0036-no-model-checks-on-release-tags.md)), no mutant and no large simulation ([ADR 0037](adr/0037-shorter-release-verification.md), [Verification](verification.md)) |
   | `publish` | Runs in the `release` environment: accepts only files whose `SHA256SUMS` has the recorded SHA-256, without executing them, then attests provenance and the SBOM of the archive and of each package, and creates the draft release with generated notes |

6. Confirm that the `test` workflow passed on the tag, which runs the mutants;
   `publish` does not wait for it. Review the draft: notes and support scope, the six assets (the archive, the `.deb`, the `.rpm`,
   the build record, the SBOM, and `SHA256SUMS`), the attestation
   links in the run summary, and the `release-e2e-evidence` artifact. Then
   publish the draft. If a gate fails before publication, delete the draft and
   the tag, fix the cause on `main`, and tag a new version.

`workflow_dispatch` runs the same build, reproducibility, qualification and verification gates
on any ref without attesting or creating a release.

### First release

`v0.1.0-rc.1` was the first tag. Its run stopped at `qualify` because
govulncheck reported GO-2026-6859 in the Go 1.27.3 standard library, so nothing
was signed or released ([release validation](release-validation.md#tag-v010-rc1)).
`v0.1.0-rc.2`, built with Go 1.27.4, passed every gate and became a draft
pre-release ([release validation](release-validation.md#tag-v010-rc2)). It was
not published, because `main` then gained garbage collection, Cold retention, and
adding streams (#50) with a catalog schema change. `v0.1.0-rc.3` passed every
gate and was published as the first pre-release
([release validation](release-validation.md#tag-v010-rc3)). Do not reuse the
`rc.1`, `rc.2` or `rc.3` names. Until #15 closes with recorded
evidence, use only tags with a hyphen: the workflow then creates a GitHub
pre-release, and its notes say that it is not production-supported. For each
new candidate:

1. Check the [repository settings](#repository-settings) below.
2. Merge the release preparation to `main` and wait for its `test`, `security`,
   and `PostgreSQL fault qualification` runs to pass. A `workflow_dispatch`
   run of `release.yml` on that commit rehearses every gate except `publish`.
3. Tag that commit and push the tag as in step 4 above.
4. Approve the `publish` job, review the draft as in step 6, and publish it.
5. Add the tag's run, `SHA256SUMS`, and attestation links to
   [release validation](release-validation.md), and verify the published assets
   from a clean directory with the commands above.

### Repository settings

These GitHub settings protect the procedure; the workflows do not configure them.
A tag push runs `release.yml` from the tagged commit. So a person who can push a
`v*` tag controls which workflow signs. The `main` ancestry check catches
mistakes, not a hostile tag. The tag ruleset is the actual control:

- Add a tag ruleset that limits creating, updating, and deleting `v*` tags to
  maintainers, and require signed tags if maintainers sign.
- Add required reviewers to the `release` environment, so the `publish` job,
  the only job in `release.yml` that requests signing or release permissions,
  waits for approval.
- Enable **immutable releases**, so published assets and their tags cannot change.
- Require the `test` and `security` checks on `main`.

## Changing release inputs

- **Go:** change the `go` directive in `go.mod`, the image tag and digest in
  `release/Dockerfile`, and the Go version in the README and getting-started
  guide together. Dependabot proposes builder image updates; one that changes the
  image's Go version fails `release-check` until `go.mod` matches.
- **musl:** when Alpine ships a new musl release, download the matching
  `musl-X.Y.Z.tar.gz` and `.asc` from musl.libc.org, verify the signature,
  replace `release/notices/musl-*-COPYRIGHT` with the tarball's `COPYRIGHT`,
  and update `toolchain.musl` in `release/licenses.json`.
- **Linked modules:** when the build reports a new, dropped, or changed module,
  read its license files, then update its expression and `notices_sha256` in
  `release/licenses.json`; the error message prints the new digest. When a
  module with an embedded-notice file changes version, such as `gozstd`,
  re-read the C headers that its prebuilt objects come from and refresh
  `release/notices/`.
- **Platforms:** add another platform only with qualification evidence for it;
  the archive name, smoke checks, and support scope assume `linux/amd64`.

### Running locally

`make release-snapshot` builds HEAD into `dist/` and smoke-tests it. It requires
Docker and network access. The smoke test also needs the `dpkg`, `rpm`,
`rpm2cpio`, and `cpio` commands to check the packages; on Debian or Ubuntu, install
them with `sudo apt-get install rpm cpio`. Behind a proxy, `VMTIER_RELEASE_DOCKER_RUN_ARGS` adds
arguments to `docker run`, such as `--network host -e HTTPS_PROXY`.
`--builder-image` substitutes a prebuilt builder; it prints a warning and is not
recorded, because an equivalent image produces identical outputs and any package
difference appears in `builder.packages`. Check either setting with
`scripts/release.py compare` against a build without it.
