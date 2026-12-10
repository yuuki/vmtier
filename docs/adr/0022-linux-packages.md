# ADR 0022: Reproducible deb and rpm packages

## Status

Accepted. `scripts/release.py` builds the packages with the archive and checks
them in `smoke`; no tag has shipped them yet. This extends
[ADR 0005](0005-release-artifacts.md), which keeps its decisions about the
binary, the builder, and attestations.

## Context

Operators on Debian, Ubuntu, RHEL, and Fedora expect to install software with
the system package manager. A package records its files, so upgrades and
removals work without manual cleanup. The release binary is static and needs no
shared libraries, so one package per format works on every distribution of that
format. The archive from ADR 0005 is still needed for other systems and for
verification, so the packages must carry the same binary and documents.

## Decision

- Build one `.deb` and one `.rpm` for `linux/amd64` in every release, from the
  same staged files as the archive. The binary is byte-identical in all three
  files.
- Write both formats in `scripts/release.py` with the standard library, as ADR
  0005 writes the archive. The packages do not depend on `dpkg-deb`, `rpmbuild`,
  or any other host packaging tool to produce their bytes.
- Install the binary at `/usr/bin/vmtier`. Put every other archive file below
  `/usr/share/doc/vmtier` at the same relative path, so `README.md`, the
  notices, `BUILD.json`, and the examples are the same in both places.
- Declare no dependencies, maintainer scripts, configuration files, service
  users, or enabled services. Installing a package changes nothing that an
  operator has configured. [Install a Linux package](../getting-started.md#install-a-linux-package)
  describes the remaining steps.
- Name the packages with the archive's base name, `vmtier-VERSION-linux-amd64`.
  The Debian and rpm version is the tag without `v`, with a pre-release written
  after `~` (`0.1.0~rc.4`), so that it sorts before its final release. The rpm
  release is `1`.
- Use fixed owners (`root`), fixed modes, `SOURCE_DATE_EPOCH` for every
  timestamp, and gzip without a name or time. Two builds must match byte for
  byte, as the archive must.
- Include the directories that the Debian data archive needs. dpkg does not
  create missing parent directories, so the `.deb` lists `usr`, `usr/bin`,
  and the parents of the documents. The `.rpm` lists only the directories it
  owns. rpm creates the parents it needs; the `filesystem` package owns the rest.
- Write an rpm with a header region, as `rpmbuild` does. Without it, rpm 4.18
  reports the package as a deprecated v3 header.
- Leave both packages unsigned. Integrity comes from `SHA256SUMS`, the
  build-provenance attestation that covers every file in that list, and the SBOM
  attestation for each package, all from ADR 0005.
- `smoke` reads each package with `dpkg-deb` and `rpm`, not with this script.
  It checks the package name, version, and architecture, the regular file list,
  file modes, digests, and the extracted contents against the verified archive.
  The release workflow installs `rpm` on each runner that runs `smoke`.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| nfpm or GoReleaser | Adds a release tool, which ADR 0005 rejects. It would need its own pin and review. |
| `dpkg-deb` and `rpmbuild` in the builder | Output would depend on host tool versions and Alpine packages, which the builder does not pin. |
| Install into `/usr/local/bin` | Packaged software belongs under `/usr`. `/usr/local` is for software that the administrator installs by hand. |
| Enable the systemd unit and create the service user in maintainer scripts | Scripts run as root on every install and upgrade. A service that starts against an operator's catalog and S3 settings could fail or change state without review. |
| Sign the packages with GPG | Needs key custody. ADR 0005 chose keyless signing through the workflow identity. |

## Consequences

- Each release has five assets and `SHA256SUMS`, not three and `SHA256SUMS`.
  The support scope does not change: the packages hold the same binary, so the
  same qualification applies.
- The packages install `/usr/bin/vmtier`, while the archive installs
  `/usr/local/bin/vmtier`. Both can be present. The example unit in
  `/usr/share/doc/vmtier/examples/systemd/` still names `/usr/local/bin/vmtier`
  and must be edited for a packaged install.
- The packages contain `BUILD.json`, so the build record cannot list the
  package checksums. `SHA256SUMS` lists them instead.
- Maintainers who run `smoke` need `dpkg-deb`, `rpm`, `rpm2cpio`, and `cpio`
  on the machine. Building needs only Python 3 and the builder.
- The `.deb` has no Debian `copyright` file. The notices in
  `/usr/share/doc/vmtier` (`LICENSE`, `NOTICE`, `THIRD_PARTY_NOTICES.md`, and
  `licenses/`) carry the license terms instead.
- The rpm `License` field names `Apache-2.0`, the license of vmtier itself,
  as the SBOM does. The packaged `licenses/` directory lists the other licenses.
