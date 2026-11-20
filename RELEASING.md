# Versioning and releases

All published connectors share one project version. Install only the connector you need;
project versions are independent of engine, Java and SDK versions.

## Status

The shared-version policy is adopted and the Actions-driven release process is implemented.
**Publication is disabled until an administrator completes [activation](#administrator-activation).**
Hosted publishing, Central namespace access and repository protection enforcement have not been
exercised or verified. Workflow files alone do not establish release readiness.

The first working development version is `0.5.0-SNAPSHOT`, not a release commitment. Historical
releases and demo/source tags retain their original artifacts and scope; do not rewrite them or
claim this process validated them. Use the canonical
[Snowflake Labs repository](https://github.com/Snowflake-Labs/snowflake-streaming-connectors).

## Shared-version policy

Use [Semantic Versioning](https://semver.org/) for the project's declared compatibility contract.
Every release publishes the parent and all connectors in its release set at the same version,
including connectors with no changes. Examples and internal tools follow the source version but
are not published products. Do not give future connectors independent versions.

| Change anywhere in the published release set | Version change after 1.0 |
|---|---|
| Backward-compatible bug or security fix | Patch |
| Backward-compatible feature, API deprecation or new connector | Minor |
| Incompatible change to a declared compatibility contract | Major |

The highest-impact change determines the project bump. A breaking Spark change would therefore
also advance an unchanged Flink connector's major version. Release notes must identify the affected
connectors and say when an unchanged connector needs no migration. Dependency upgrades are assessed
by their effect on consumers, not by copying the dependency's version increment.

Before 1.0, minor versions carry features or breaking changes; patches contain compatible fixes.
List breaking changes and migration steps explicitly even during preview. Version 1.0 establishes
the stable compatibility contract; public availability alone does not establish that stability.

Community support and connector maturity are separate from API compatibility. A connector published
in a normal 1.x release follows the shared SemVer contract even if labelled Preview. Keep genuinely
unstable additions source-only, or distribute them in a project prerelease. Adding a connector at
the current project version does not imply the same production qualification as older connectors.

Documentation and CI-only changes do not require an immediate binary release. Include them in the
next appropriate release; if a new artifact is published, it needs a new immutable version.

## Compatibility contract

Each connector must declare its application API and operational compatibility scope before promising
stability. Review these surfaces when choosing a version:

- Public application API and extension points, including dependency types exposed in signatures.
- Configuration names, validation, documented defaults, record serialization and metadata shape.
- Delivery guarantees, error behavior, timeout meaning and documented metrics.
- Supported engine and Java baselines; removing a supported baseline is a breaking change.
- Durable channel identities and offset formats, and persisted state where compatibility is promised.

Java `public` visibility alone is not the API boundary. Documented application types include
`ClientBuilderCustomizer` in `core`, and `SourcePosition` and `SourcePositionExtractor` in `flink`.
Excluding the whole `core` package would omit an application extension point. Conversely, some public
classes are internal implementation details. Define the supported surface explicitly before enforcing
a binary API baseline; do not silently narrow an existing promise.

Current Flink recovery uses Snowflake channel names and committed tokens. The connector implements
plain Flink `Sink`, not a separately versioned checkpoint-state serializer. Existing tests do not
establish release-to-release savepoint restore or rescale compatibility. Do not add those guarantees
through a versioning document. See the [Flink reference](snowflake-streaming-flink/docs/reference.md)
and [test coverage](CONTRIBUTING.md#flink-test-coverage-and-evidence).

Release notes need a per-connector compatibility table distinguishing declared engine/Java support,
exact tested combinations, maturity and qualification limitations. Keep SDK versions separate from
the project version. A release snapshot preserves this table so later documentation changes do not
silently extend an older release's compatibility claims.

## Version and tag lifecycle

Keep the root POM as the version authority. Children inherit that version; inter-module dependencies
use `${project.version}`. Preparation updates explicit parent references with the pinned Maven
Versions plugin and checks reactor convergence. Do not add a separate `VERSION` file or independently
version future connectors.

| Build | Example version | Tag |
|---|---|---|
| Development | `0.5.0-SNAPSHOT` | None |
| Release candidate | `0.5.0-rc.1` | `v0.5.0-rc.1` |
| Normal release | `0.5.0` | `v0.5.0` |

Ordinary development uses a snapshot. A reviewed preparation PR commits the selected non-snapshot
version, notes and `release/prepared.json`. Its changelog heading uses `Prepared YYYY-MM-DD`;
that date records preparation, not publication. Merging the PR creates neither a tag nor a release.

Publication creates an annotated tag at that PR's exact merge SHA, not the current `main` head. The
tag must equal `v` plus the POM version. When `RELEASE_SIGNING_FINGERPRINT` is configured, the tag and
Maven artifacts are signed in a step-local ephemeral keyring and verified against that full
fingerprint. Candidates are immutable prereleases, not latest stable releases. Build a final version
from its own reviewed commit; never rename candidate JARs or move an existing tag.

## Administrator activation

Publication is decoupled into two environments so GitHub Releases can be activated before or
independently of Maven Central:

### Phase 1: GitHub Releases (`github-release`)

1. Enable Actions and allow GitHub Actions to create pull requests with `GITHUB_TOKEN`. Protect
   `main` with required reviews and CI checks (`Java verification`, `Python tooling tests` and
   `CI gate`). Verify those rules as an administrator.
2. Create the `github-release` environment with **required reviewers** and **Prevent self-review**
   (`prevent_self_review`) enabled. Restrict deployment to `main`.
3. Optionally configure GPG signing for GitHub Releases: set the repository variable
   `RELEASE_SIGNING_FINGERPRINT` to the full fingerprint and store `RELEASE_GPG_PRIVATE_KEY` and
   `RELEASE_GPG_PASSPHRASE` in `github-release`. When `RELEASE_SIGNING_FINGERPRINT` is unset,
   `github-release` creates an unsigned annotated tag and publishes the staged artifacts, checksum
   sidecars, `SHA256SUMS`, `release-manifest.json` and CycloneDX SBOMs without `.asc` sidecars.
4. Set the repository variable `RELEASE_PUBLISH_ENABLED` to `true` once `main` branch protection and
   `github-release` reviewers are active. `github-release` works while the repository is private as
   well as after public cutover.

### Phase 2: Maven Central (`maven-central`, additive)

1. Confirm public release approval, make the canonical repository public, and verify Sonatype Central
   Portal publishing permission for `com.snowflake.labs`. Confirm signing-key custody and public-key
   distribution.
2. Create the `maven-central` environment with **required reviewers** and **Prevent self-review**
   (`prevent_self_review`) enabled. Restrict deployment to `main`.
3. Set the repository variable `RELEASE_SIGNING_FINGERPRINT` to the approved full fingerprint and
   store `RELEASE_GPG_PRIVATE_KEY`, `RELEASE_GPG_PASSPHRASE`, `CENTRAL_TOKEN_USERNAME` and
   `CENTRAL_TOKEN_PASSWORD` as secrets in `maven-central`. Never put secret values in source, workflow
   inputs, logs or chat; PR CI receives no release secrets.
4. Set the repository variable `MAVEN_CENTRAL_ENABLED` to `true` once the repository is public and
   Central credentials and signing keys are verified.

Preflight checks activation flags, environment reviewers, self-review prevention and `main` protected
status before validation and again after environment approval (`maven-central` additionally requires
public repository visibility, `MAVEN_CENTRAL_ENABLED=true` and a full `RELEASE_SIGNING_FINGERPRINT`).
Administrators must verify the required-review/check configuration; preflight does not certify its
completeness. Bot-created PR checks may need approval or an explicit CI run before merge. Do not
bypass required checks or substitute a passing check from another SHA.

## Maintainer sequence

Use Actions for normal releases; do not run manual Maven deployment or create release tags locally.

1. Run **Prepare release** from `main`. Choose `current` to remove `-SNAPSHOT`, or `patch`, `minor`
   or `major` to increment the latest normal changelog release. Use `explicit` with `version` for an
   exact version or candidate. Optionally supply `next_version` ending in `-SNAPSHOT`; the default is
   the next patch snapshot for a normal release, or the same base snapshot for a candidate.
2. Review the generated `release/v<version>` PR: selected version, all parent references, affected
   connectors, migration notes, compatibility table and next-development target. Keep code changes
   outside this metadata-only PR. Approve any pending checks, then merge through normal review.
   **Merge does not publish.** Other PRs may continue integrating.
3. Run **Publish release** from `main` with `release_pr` set to that merged preparation PR's number,
   and set `publish_maven_central` to `true` when also publishing to Maven Central (default `false`).
   The resolver checks the same-repository PR, allowed paths, prepared metadata, POM versions and
   `main` ancestry. It selects the immutable merge SHA even if `main` has advanced.
4. Inspect the reusable CI results for that SHA. Java, Python and `CI gate` checks must pass. Release
   CI uses `release-artifacts,release-validation` and produces the unsigned `release-validation`
   artifact without release credentials or Maven caches.
5. A required reviewer approves the `github-release` environment job after checking version, SHA,
   compatibility notes and validation output. The job downloads the same run's validated artifacts,
   rechecks protections, stages checksums (and signs `.asc` sidecars and the annotated tag inside a
   step-local ephemeral `GNUPGHOME` destroyed on step exit when `RELEASE_SIGNING_FINGERPRINT` is
   set), creates a draft GitHub Release from the merged `CHANGELOG.md` section, uploads and
   byte-verifies every asset's SHA-256 via the GitHub API, and undrafts the release.
6. When `publish_maven_central` is `true`, a required reviewer approves the `maven-central`
   environment job. It downloads the same run's `release-validation` artifact, rechecks public
   visibility and Maven Central prerequisites, signs the Maven bundle inside a step-local ephemeral
   `GNUPGHOME` destroyed before network upload, uploads the `USER_MANAGED` bundle to Sonatype Central
   Portal, polls to `PUBLISHED`, and verifies every published POM and JAR's SHA-256 on
   `repo.maven.apache.org`.
7. Once `github-release` succeeds (and `maven-central` succeeds or is skipped), the workflow opens
   the next-snapshot PR. Review and merge that PR; it is not auto-merged.

Workflow definitions: [Prepare release](.github/workflows/prepare-release.yml),
[Publish release](.github/workflows/publish-release.yml) and [reusable CI](.github/workflows/ci.yml).
The helpers are `scripts/release.py`, `scripts/release_pr.py`, `scripts/release_artifacts.py` and
`scripts/release_publish.py`. They use Python's standard library with no new Python dependencies.

## Artifact contract

[release/artifacts.json](release/artifacts.json) classifies every reactor module. Coordinates and
versions come from POMs; unclassified modules, version drift and public dependencies on internal
modules fail validation.

| Module | Release output |
|---|---|
| Root parent | Matching `snowflake-streaming-connectors-parent` POM |
| `snowflake-streaming-flink` | Thin JAR, POM, sources JAR and Javadoc JAR |
| `tools/connector-benchmark` | Local/CI tooling only; no release bundle |
| `examples/flink-quickstart` | Source example and local runnable JAR only; no registry artifact |

Keep the attached test JAR for benchmark tests, but exclude it from publication. Staging uses an
explicit artifact allowlist, not a `target/*.jar` glob, and rejects missing artifacts, leaked test
content, mismatched coordinates and unexpected staged files. Adding a connector requires an inventory
entry, a standalone consumer fixture and packaging configuration; do not create placeholder modules.

`release-artifacts` generates unsigned sources/Javadoc and a CycloneDX software bill of materials
(SBOM) in JSON and XML. The SBOM covers compile/runtime dependencies, excluding test, provided and
system scopes. It is not an inventory of everything embedded in SDK native or shaded binaries.

The unsigned stage contains a Maven-layout directory, flat GitHub assets, LICENSE/NOTICE,
`SHA256SUMS` and a manifest recording version, full source SHA, dirty-checkout status, Java/Maven versions, coordinates and
hashes. Generated output stays under ignored `target/`, never in Git. GitHub-generated source archives
are source snapshots, not substitutes for Maven sources JARs.

Central receives only the parent/connector POMs and JARs with signatures and checksum sidecars.
GitHub receives the identical public originals (plus `.asc` signatures when signing is configured),
SBOMs, LICENSE/NOTICE, manifest and checksums. Jobs that access signing or publishing secrets never
upload Actions workflow artifacts.

## CI checks and limits

Same-repository PR/main CI builds the complete reactor with `release-artifacts`, checks that live
tests were skipped, checks packaged runtime loading, validates the inventory and stages unsigned
artifacts. It then tests an isolated consumer outside the reactor with a fresh local Maven repository,
staged public artifacts and public external dependencies. `CI gate` requires both Java and Python
verification to report `success` so a skipped fork PR check never counts as passing on `main`. See
[local commands](CONTRIBUTING.md#continuous-integration).

Exact-SHA release CI adds `release-validation`: Maven Enforcer rejects snapshot project versions and
resolved transitive snapshot dependencies. Release CI restores no PR Maven caches, accepts no
executable PR artifacts, receives no signing or Central secrets, and uploads the unsigned
`release-validation` artifact (seven-day retention) only when invoked for exact-SHA release
validation. Publishing jobs consume only their own run's validation artifact.

Workflows restrict official actions to the exact references permitted by the Snowflake-Labs
organization allowlist (full commit SHAs where present in the allowlist, and major-version tags where
the organization allowlist only permits tag patterns). Release Maven plugins are version-pinned; the
wrapper verifies its Maven distribution checksum, and builds and consumer checks use strict checksum
verification. These controls do not establish reproducible builds or assurance against known
vulnerabilities (CVEs).

Review dependency and workflow changes before merging, including transitive dependencies and new
repositories or plugin executions. Dependabot proposes updates; it does not auto-merge them. Enable
dependency alerts and dependency review where the repository's GitHub plan supports them. Those
services are not assumed enabled by these workflows. Keep release credentials out of build steps,
and do not add downloaded shell scripts or unpinned third-party actions to bypass these controls.

Java API diff/japicmp enforcement is **not implemented**. Introduce an explicit declared-API baseline
once a prior public artifact is retrievable; never count a missing baseline as a passing comparison.
API comparisons cannot replace review of configuration, delivery or runtime compatibility. Native and
shaded dependency SBOM coverage and license review remain gaps. An SBOM or Central validation does
not establish legal clearance. Hosted publication has not been exercised, and these checks do not
qualify additional Java/engine combinations or real-service behavior.

## Interrupted publication

`github-release` and `maven-central` are separate stages and never upload secret-bearing workflow
artifacts:

1. **GitHub Release (`github-release`):** Tag creation and release finalization are idempotent when
   re-run against the same merged preparation PR if the annotated tag points to the exact merge SHA
   and any existing release assets match the expected inventory and SHA-256 digests. Partial or
   mismatched assets fail closed without overwriting (`--clobber` is never used); inspect and delete
   an incomplete draft release before re-running.
2. **Maven Central (`maven-central`):** Uploads use `USER_MANAGED` deployments named
   `<version>-<sha>-<bundle_zip_sha256>`. If a runner disconnects or times out after uploading to
   Sonatype Central Portal, sign in to the Sonatype Central Portal UI, inspect the deployment by its
   recorded name, and either publish a `VALIDATED` deployment (then verify SHA-256 digests on
   `repo.maven.apache.org`) or drop an incomplete/failed deployment before re-running.
3. **Next-development PR (`next-snapshot`):** If only `next-snapshot` failed after publication
   succeeded, re-run or open the snapshot bump separately rather than repeating artifact publication.

Never overwrite published artifacts, silently omit a connector or move a tag to repair a partial
release. Changed source requires a new reviewed version and tag. Do not announce completion while any
declared artifact is missing or unverified.
