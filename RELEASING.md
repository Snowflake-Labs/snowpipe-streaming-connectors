# Versioning and releases

All published connectors share one project version. Customers install the connector they need;
they do not need every connector. Project versions are independent of engine, Java and SDK versions.

## Status

The shared-version policy below is adopted. The release lifecycle and additional automation are a
design to implement, not a working publisher or permission to release. Existing distribution uses
GitHub Releases. Maven Central publication and namespace access are not configured or verified.

The [CI workflow](.github/workflows/ci.yml) defines credential-free Java and Python checks. It does
not validate tags, build a Central bundle, sign artifacts or publish releases. Hosted execution and
required-check enforcement must be verified separately from the workflow's presence in Git.

Historical releases and demo/source tags retain their original artifacts and scope. Do not rewrite
them or claim they were validated by this process.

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

## Proposed version and tag lifecycle

Keep the root POM as the version authority. Children inherit that version, and inter-module
dependencies use `${project.version}`. Update explicit parent references together with Maven's
Versions plugin and validate reactor convergence. Do not add an independent `VERSION` file.

The existing literal-version model also works with the artifact inspector. Changing to `${revision}`
would require adapting that reader and, on Maven 3, flattening published POMs. It is not needed for
shared versioning. See [Maven CI-friendly versions](https://maven.apache.org/guides/mini/guide-maven-ci-friendly.html).

| Build | Example coordinate version | Git tag |
|---|---|---|
| Development | `0.5.0-SNAPSHOT` | None |
| Release candidate | `0.5.0-rc.1` | `v0.5.0-rc.1` |
| Normal release | `0.5.0` | `v0.5.0` |

These are examples, not published or scheduled versions. Moving development off the already released
`0.4.2` coordinate is an implementation follow-up; `0.5.0-SNAPSHOT` is the proposed working target.
It can change when the accumulated release impact warrants it.

Ordinary development stays on a snapshot. A reviewed release-preparation PR is the explicit exception:
it commits the exact non-snapshot version and finalized release notes. Tag its approved merge commit,
then advance development to the next snapshot in a follow-up change. No bot chooses a version from
commit prefixes, creates a release for every merge or modifies POMs only inside a publishing runner.

Use signed annotated `vX.Y.Z` tags, or `vX.Y.Z-rc.N` for candidates. The tag must resolve to the exact
reviewed commit and equal `v` plus the POM version. Do not publish from moving `latest`/`v1` aliases,
arbitrary branch heads, or a different commit that happens to have the same version. Verify signatures
against the approved maintainer identities, not merely the existence of a signature.

A candidate is immutable too. Build the final version separately from its final-version commit;
never rename candidate JARs. Preserve old tags if a candidate is rejected and use a new candidate
identifier. Existing historical tags are not relabelled to fit this naming policy.

## Proposed artifact contract

Classify every reactor module explicitly as published or development-only in a small
`release/artifacts.json` inventory when this automation is implemented. Store module paths and
classification there; derive coordinates/version from POMs rather than copying them into another
version authority. Fail validation for unclassified new modules.

| Module | Intended delivery |
|---|---|
| Root parent | Matching `snowflake-streaming-connectors-parent` POM |
| `snowflake-streaming-flink` | Thin JAR, POM, sources JAR and Javadoc JAR |
| `tools/connector-benchmark` | Local/CI test tooling only; no published runtime bundle |
| `examples/flink-quickstart` | Source example and local runnable JAR only; no registry artifact |
| Future connectors/core | Add explicitly when implemented and ready; same project version |

Keep the connector's attached test JAR available to benchmark tests. Exclude it from the publication
set instead of removing a reactor dependency. Do not assemble releases from `**/target/*.jar`.
Existing Maven-deploy skip settings do not prove that a future Central publisher excludes these
modules or classifiers; inspect the actual staged bundle and fail on any unexpected file.

Do not extract core or create placeholder Spark/Beam modules for release tooling. A BOM becomes useful
when consumers need to select several public modules together; it is not required for one connector.

| Location | What belongs there |
|---|---|
| Git | Source, tests, POMs, wrapper, workflows, artifact inventory, compatibility declarations, changelog and maintainer docs |
| Ignored `target/` | Classes, packaged JARs, reports and generated staging output |
| PR/main workflow artifacts | Short-lived reports and labelled unsigned validation outputs, not official releases |
| Maven Central | Explicit public artifact set, required signatures and checksums |
| GitHub Releases | Release/upgrade notes, compatibility summary, identical public artifacts, LICENSE/NOTICE, SHA-256 checksums, SBOM and release manifest |

Do not commit generated JARs, runtime bundles, credentials or generated release manifests. The
script-only Maven wrapper remains source-controlled build tooling. GitHub-generated source archives
are source snapshots, not substitutes for Maven sources JARs or a binary distribution.

Generate the release manifest from validated artifacts: project version, tag, full commit SHA,
actual build-tool versions, coordinates, hashes and evidence links. Describe distributed dependencies
in the SBOM; do not present the entire test/build dependency graph as shipped runtime content. Shaded
or native dependency coverage requires separate verification. Neither an SBOM nor Central validation
replaces legal clearance.

## Proposed CI and release gates

Extend the existing checks rather than maintaining unrelated PR and release test suites. The full
reactor remains the baseline; any future engine/JDK matrix must reflect that connector's declared
support. Add new modules to report and live-test inventories when they arrive. Do not infer that a
single JDK 21/Flink build tests a future Spark connector.

| Stage | Checks and output | Authority |
|---|---|---|
| PR/main | Existing offline tests, live-test skip assertions and runtime check; add shared-version convergence, module classification, unsigned source/Javadoc generation, POM metadata and artifact-content checks | Read-only repository token; no service credentials |
| Release preparation | Reviewed change impact, exact version, per-connector notes/migration instructions and compatibility table; validate public-artifact consumption outside the reactor | Maintainer-reviewed PR; no publication |
| Tag validation | Exact tag/POM/commit identity, trusted signature and reviewed main ancestry, same tests, complete release set, no snapshot dependencies, hashes and repeatability checks | Credential-free build; no publication |
| Publication | Exact approved tag/commit, trusted isolated build, complete signed bundle, Central validation, post-publish coordinate checks and matching GitHub assets | Separate release approval and scoped credentials |

Generate sources/Javadoc and validate unsigned artifacts without enabling a publisher. Use standard
Maven plugins for version changes, convergence and snapshot-dependency checks. The release gate must
check full dependency resolution; POM text checks alone cannot establish the transitive graph.

Consumer validation must run outside the reactor with a fresh local repository, supplied only with
the staged public artifacts and public external dependencies. It must not succeed because a parent,
test JAR or unrelated module was already installed on the maintainer's machine.

Once a retrievable prior public release exists, compare the declared Java API with an explicit
baseline using japicmp. A missing required baseline is an error, not a successful compatibility check.
The first Central release establishes that public baseline; a prior private-release comparison can
be performed separately by maintainers. API checks do not detect every configuration, delivery or
runtime break. Keep behavioral tests and human change-impact review alongside them.

Use a stable build timestamp and record the build environment. Verify repeated builds before claiming
reproducibility; pinning Maven alone is insufficient. Release builds must not consume executable PR
artifacts or PR-controlled caches. After validation, signing, Central upload and GitHub asset upload
must preserve the validated artifact bytes rather than rebuilding them independently at each stage.

## Proposed maintainer sequence

1. Prepare the release PR: select the shared version, update all POM references, finalize changelog
   entries grouped by connector/shared core and record compatibility/migration information.
2. Review and merge the PR. Verify checks on the actual merge commit; a green check on its earlier
   branch head is not proof for a different commit.
3. Explicitly create and push the signed annotated release tag at that commit. The tag identifies
   source; it is not permission to publish. Continue development on the next snapshot.
4. Run tag validation and inspect its outputs. A green tag build establishes publication readiness
   evidence, not a published release or real-service qualification.
5. Explicitly approve publication for that tag and resolved SHA. Recheck tag identity, build in a
   trusted isolated environment, validate/sign the artifact set, then stage it through Central Portal.
6. Inspect the staged deployment before making it public. Verify every expected coordinate directly
   on Central, then finalize the GitHub Release with matching bytes and release notes. Mark candidates
   as prereleases, not latest stable releases.

Keep Central credentials and signing material outside PR CI, in the approved release environment or
organizational release service. GitHub release write permissions belong only to the release job.
Namespace access, OSS/legal approval and release protection/signing custody remain prerequisites;
none is established by this design. A future maintenance branch requires an explicit support decision
and the same checks rather than automatic perpetual support for every major version.

Until Central publication is available and approved, use the existing GitHub-only release path with
explicit distribution status. Do not advertise Central coordinates before they exist. A GitHub release
and Central deployment are separate operations; do not assume they are atomic.

On failure, inspect deployment state before retrying. A transient failure may allow resuming the
same validated deployment. Changed source requires a new tag/version; already published bytes cannot
be replaced. Never silently omit a connector, overwrite an artifact, move a tag, or announce a complete
release while part of the declared artifact set is missing.

## Implementation sequence

This document records policy and design only. Implement in reviewable increments:

1. Snapshot/version discipline, declared application API and artifact inventory with regression tests.
2. Unsigned sources/Javadoc packaging, consumer validation and credential-free tag/release checks.
3. Authorized signing, Central publishing and GitHub release finalization after access/approval setup.

Negative tests should reject version drift, unclassified modules, malformed or mismatched tags,
snapshots in releases, missing public artifacts, leaked fixtures, duplicate coordinates and incomplete
publication. Preserve the source-built latest-main quickstart and the existing reliability tests.
Repository settings, tag creation and publishing require their own approval; completing these tests
does not authorize them.

## Tool references

- [Versions plugin: set the reactor version](https://www.mojohaus.org/versions/versions-maven-plugin/set-mojo.html)
- [Maven reactor convergence](https://maven.apache.org/enforcer/enforcer-rules/reactorModuleConvergence.html)
- [Reject snapshot dependencies](https://maven.apache.org/enforcer/enforcer-rules/requireReleaseDeps.html)
- [Maven reproducible builds](https://maven.apache.org/guides/mini/guide-reproducible-builds.html)
- [Central requirements](https://central.sonatype.org/publish/requirements/)
- [Central Portal Maven publishing](https://central.sonatype.org/publish/publish-portal-maven/)
- [japicmp API comparison](https://github.com/siom79/japicmp)

Central's `skipUpload` prepares a bundle without upload; `skipPublishing` excludes a module entirely.
`autoPublish=false` still uploads for validation and is not an offline mode. Source/Javadoc generation,
signing and exact artifact selection are separate concerns. Validate these boundaries when configuring
the publisher, including the exclusion of attached test JARs.
