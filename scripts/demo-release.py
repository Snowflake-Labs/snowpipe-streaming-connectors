#!/usr/bin/env python3
"""Package and run the fixed two-worker demo. No account calls during build/plan."""
import argparse
import json
from pathlib import Path
import shutil
import zipfile

import capacity_live as live
import capacity_evidence as evidence

VERSION = "0.4.2-demo.1"
ROOT = live.ROOT
BUNDLE = ROOT / ".integration-runs" / ("demo-" + VERSION + "-candidate2")
CLASSES = {"CapacityLive", "CapacityWorkload", "CapacityProcess", "CapacityMetrics", "CapacitySource",
           "CapacityConfig", "CapacityPacer", "CapacityLoadScreen", "CapacityCluster", "CapacityWriterEvidence",
           "CapacityHeadroom", "DeliveryVerifier", "LiveReconciliationEvidence"}


def build():
    if BUNDLE.exists():
        raise ValueError("Frozen bundle already exists; do not overwrite")
    live.shared.run_process(["mvn", "-q", "-f", str(ROOT / "pom.xml"), "clean", "verify"], live.local.environment(), 600)
    package()


def package():
    if BUNDLE.exists():
        raise ValueError("Frozen bundle already exists; do not overwrite")
    BUNDLE.mkdir(parents=True)
    lib = BUNDLE / "lib"
    lib.mkdir()
    live.shared.run_process(["mvn", "-q", "-f", str(ROOT / "scripts/demo-runtime.pom.xml"), "clean",
        "org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies", "-DincludeScope=runtime",
        "-DoutputDirectory=" + str(lib)], live.local.environment(), 300)
    target = live.local.MODULE / "target"
    jar = target / f"snowflake-streaming-flink-{VERSION}.jar"
    shutil.copy2(jar, lib / jar.name)
    with zipfile.ZipFile(BUNDLE / "runner.jar", "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted((target / "test-classes").rglob("*.class")):
            if path.name.split("$")[0].split(".")[0] in CLASSES:
                archive.write(path, str(path.relative_to(target / "test-classes")))
        for name in ("reconciliation-build.properties", "log4j2-test.properties", "META-INF/services/org.apache.flink.metrics.reporter.MetricReporterFactory"):
            path = target / "test-classes" / name
            if path.exists():
                archive.write(path, "log4j2.properties" if name.startswith("log4j2") else name)
    for source, name in ((ROOT / "pom.xml", "parent.pom.xml"), (live.local.MODULE / "pom.xml", "connector.pom.xml"),
                         (ROOT / "scripts/demo-runtime.pom.xml", "runtime.pom.xml"), (ROOT / "LICENSE", "LICENSE"),
                         (ROOT / "scripts/demo-README.md", "README.md"),
                         (ROOT / "scripts/capacity.Dockerfile", "capacity.Dockerfile")):
        shutil.copy2(source, BUNDLE / name)
    scripts = BUNDLE / "scripts"
    scripts.mkdir()
    for name in ("demo-release.py", "capacity_live.py", "capacity.py", "capacity_evidence.py", "capacity_screen.py", "reconciliation_it.py", "requirements-it.txt"):
        shutil.copy2(ROOT / "scripts" / name, scripts / name)
    (scripts / "sql").mkdir()
    shutil.copy2(ROOT / "scripts/sql/create_reconciliation_table.sql", scripts / "sql/create_reconciliation_table.sql")
    inventory = {str(path.relative_to(BUNDLE)): evidence.file_digest(path) for path in sorted(BUNDLE.rglob("*")) if path.is_file()}
    evidence.write_json(BUNDLE / "dependencies.json", {"version": VERSION, "files": inventory})
    (BUNDLE / "SHA256SUMS").write_text("".join(f"{digest}  {name}\n" for name, digest in inventory.items()))
    with zipfile.ZipFile(BUNDLE / "runner.jar") as archive:
        if any("Fake" in name or "Test" in name or "Probe" in name for name in archive.namelist()):
            raise ValueError("Test code in release runner")
    print(BUNDLE)


def plan(connection, image):
    work = live.DEFAULT_WORK | dict(rate=16000, warmup=10, duration=60, checkpoint=10, partitions=4, workers=2)
    result = live.make_plan(live.shared.read_config(connection), work, image, "flink")
    result["artifactRuntime"] = {"directory": str(BUNDLE.relative_to(ROOT)),
        "sha256": {str(path.relative_to(BUNDLE)): evidence.file_digest(path) for path in sorted(BUNDLE.rglob("*")) if path.is_file()}}
    if not result["artifactRuntime"]["sha256"]:
        raise ValueError("Build bundle first")
    live.validate_plan(result)
    live.verify_artifacts(result)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("build", "plan"))
    parser.add_argument("--connection")
    parser.add_argument("--image")
    args = parser.parse_args()
    if args.action == "build":
        build()
    else:
        print(json.dumps(plan(args.connection, args.image), indent=2))
