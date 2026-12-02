# Security Policy

`snowpipe-streaming-connectors` is a community-developed pre-1.0 (`0.x`) project, not an official
Snowflake offering. It comes with no production support, warranty, or security certification claim.

## Supported versions

All published connectors share a single project release version; see
[Versioning and releases](RELEASING.md#shared-version-policy).

| Version | Supported |
|---|---|
| Latest published `0.x` release (and `main` prior to `1.0`) | Yes |
| Earlier `0.x` releases, `-rc` candidates, `-SNAPSHOT` builds, and demo/source tags | No |

Security fixes land on `main` and are included in the next published release. Fixes are not
backported to earlier `0.x` releases or prerelease candidates. Upgrade to the latest release before
reporting an issue.

## Reporting a vulnerability

**Do not open a public GitHub issue, pull request, or discussion for a security vulnerability.**

Report suspected vulnerabilities privately through one of these channels:

1. **Snowflake HackerOne program:** submit a report through the
   [Snowflake HackerOne program](https://hackerone.com/snowflake?type=team).
2. **GitHub Private Vulnerability Reporting:** open the repository's **Security** tab and select
   **Report a vulnerability** to open a private advisory with the maintainers.
3. **Email:** contact the Snowflake security team at
   [security@snowflake.com](mailto:security@snowflake.com) for other security-related questions or
   concerns.

Include the following details in your report:

- Affected connector module (`snowpipe-streaming-flink`) or shared component (`core`, build/release
  scripts, or benchmark tooling).
- Project version or commit SHA, along with Apache Flink, JDK, and `com.snowflake:snowpipe-streaming`
  SDK versions.
- Delivery mode and sink configuration using placeholder identifiers (such as `myorg-myaccount`).
- Minimal steps to reproduce and potential impact.

Never include real private keys, key passphrases, OAuth tokens, live account URLs, or customer data
in vulnerability reports, issues, or pull requests.

## Credential and diagnostic safety

When operating the connectors in your own environment:

- **Credential handling:** key-pair credentials, client properties, and serializable
  `customizeClient` fields travel with the job graph. Load secrets from a secret store, prefer
  resolving credentials at runtime on the worker inside `customizeClient`, and restrict access to
  the Flink cluster. See [Authentication](snowpipe-streaming-flink/docs/reference.md#authentication)
  and [Security](snowpipe-streaming-flink/docs/reference.md#security).
- **Logs and exceptions:** connector-authored log messages and exception wrappers omit credential
  properties, row payloads, and raw server messages, but **original exception causes are retained**
  for debugging. Flink, the Snowpipe Streaming SDK, or application code may log those causes and
  stack traces. Restrict access to cluster logs and apply your platform's log-redaction controls.
  See [Diagnostic safety](snowpipe-streaming-flink/docs/reference.md#diagnostic-safety).
- **Build and release verification:** CI and release verification scope, SBOM coverage limits, and
  artifact verification steps are documented in
  [Versioning and releases](RELEASING.md#ci-checks-and-limits).
