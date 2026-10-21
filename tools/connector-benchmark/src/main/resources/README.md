# Internal connector benchmark runtime

Build: ${project.groupId}:${project.artifactId}:${project.version}.
Connector: ${project.version}; Flink: ${flink.version}; SDK: ${snowpipe-streaming.version}.

This directory is a local execution bundle for repository development, not a release asset or public
benchmark API. Maven deployment is disabled for this module and no tarball is generated. Fakes, test
probes and JUnit are excluded; they are separate test-only artifacts.

From the matching source checkout, use `scripts/capacity_live.py` with `--runtime` pointing here.
See `scripts/measurement.md` for the canonical build, offline packaged smoke and approval-gated live
commands. The controller checks embedded build identity and checksums before launching. Keep the
matching Maven-resolved SDK available in the local repository: its shaded JAR has no SDK-version
manifest, so preflight verifies it against the resolved artifact bytes.

To check runtime classloading without credentials or test fixtures:

```bash
java -jar runner.jar --check-runtime
```

No live runs are authorized by building this artifact or running that check.
