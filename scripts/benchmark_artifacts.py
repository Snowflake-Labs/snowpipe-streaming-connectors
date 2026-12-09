"""Current packaged benchmark identity; no account or process operations."""
import hashlib
import shutil
from pathlib import Path
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[1]
MODULE = ROOT / "tools/connector-benchmark"
RUNTIME = MODULE / "target/runtime"
NS = {"m": "http://maven.apache.org/POM/4.0.0"}


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def properties(data):
    return dict(line.split("=", 1) for line in data.decode().splitlines()
                if line.strip() and not line.startswith("#") and "=" in line)


def source_versions():
    root = ET.parse(ROOT / "pom.xml").getroot()
    version = root.findtext("m:version", namespaces=NS)
    if version == "${revision}${changelist}":
        version = (root.findtext("m:properties/m:revision", default="", namespaces=NS)
                   + root.findtext("m:properties/m:changelist", default="", namespaces=NS))
    return {"connector": version,
            "flink": root.findtext("m:properties/m:flink.version", namespaces=NS),
            "sdk": root.findtext("m:properties/m:snowpipe-streaming.version", namespaces=NS)}


def runtime_jar(lib, artifact):
    # Require a version after the artifact ID so snowpipe-streaming does not match snowpipe-streaming-flink.
    matches = list(lib.glob(artifact + "-[0-9]*.jar"))
    if len(matches) != 1:
        raise ValueError("Missing or duplicate runtime artifact: " + artifact)
    return matches[0]


def inspect_runtime(directory=RUNTIME):
    directory = Path(directory).resolve()
    with zipfile.ZipFile(directory / "runner.jar") as archive:
        build = properties(archive.read("benchmark-build.properties"))
        forbidden = [name for name in archive.namelist() if "/testing/" in name or
                     name.rsplit("/", 1)[-1].startswith(("Fake", "Test")) or "Probe" in name or
                     name.rsplit("/", 1)[-1].split("$", 1)[0].removesuffix(".class").endswith("Test")]
        if forbidden:
            raise ValueError("Test code in benchmark runtime")
    versions = {key: build[key] for key in ("connector", "flink", "sdk")}
    if versions != source_versions() or build["benchmark"] != versions["connector"]:
        raise ValueError("Built benchmark identity differs from current source; run mvn clean verify")
    with zipfile.ZipFile(directory / "runner.jar") as archive:
        if archive.read("capacity-log4j2.properties") != (MODULE / "src/main/resources/capacity-log4j2.properties").read_bytes():
            raise ValueError("Packaged logging configuration missing or stale")
        descriptor = "META-INF/services/org.apache.flink.metrics.reporter.MetricReporterFactory"
        if descriptor not in archive.namelist() or archive.read(descriptor).decode().strip() != "com.snowflake.labs.streaming.flink.CapacityMetrics$Factory":
            raise ValueError("Packaged metric reporter descriptor missing")
    origins = {"runner": "file:/work/runner.jar"}
    for key, group, artifact in (("connector", "com.snowflake.labs", "snowpipe-streaming-flink"),
                                  ("flink", "org.apache.flink", "flink-streaming-java"),
                                  ("sdk", "com.snowflake", "snowpipe-streaming")):
        jar = runtime_jar(directory / "lib", artifact)
        with zipfile.ZipFile(jar) as archive:
            if key == "flink":
                manifest = archive.read("META-INF/MANIFEST.MF").decode()
                identity = dict(line.split(": ", 1) for line in manifest.splitlines() if ": " in line)
                valid = identity.get("Implementation-Version") == versions[key]
            elif key == "sdk":
                # This published shaded JAR has no SDK pom.properties or versioned manifest.
                # Compare its bytes to the exact Maven-resolved coordinate, not its filename alone.
                resolved = Path.home() / ".m2/repository/com/snowflake" / artifact / versions[key] / f"{artifact}-{versions[key]}.jar"
                valid = resolved.is_file() and digest(jar) == digest(resolved)
            else:
                identity = properties(archive.read(f"META-INF/maven/{group}/{artifact}/pom.properties"))
                valid = identity.get("version") == versions[key] and identity.get("artifactId") == artifact
        if not valid:
            raise ValueError("Runtime JAR identity mismatch: " + artifact)
        origins[key] = "file:/work/lib/" + jar.name
    if any(any(word in path.name.lower() for word in ("junit", "assertj", "test-utils", "-tests.jar"))
           for path in (directory / "lib").glob("*.jar")):
        raise ValueError("Test dependencies in benchmark runtime")
    files = {str(path.relative_to(directory)): digest(path) for path in sorted(directory.rglob("*")) if path.is_file()}
    return {"directory": str(directory.relative_to(ROOT)), "sha256": files, "versions": versions, "origins": origins}


def verify(runtime):
    if inspect_runtime(ROOT / runtime["directory"]) != runtime:
        raise ValueError("Packaged runtime changed since planning")


def test_classpath():
    return f"{MODULE}/target/test-classes:{MODULE}/target/classes:{MODULE}/target/test-lib/*"


def with_test_fixtures(directory, runtime=RUNTIME):
    identity = inspect_runtime(runtime)
    destination = Path(directory) / "runtime"
    shutil.copytree(ROOT / identity["directory"], destination)
    fixtures = destination / "fixtures"
    fixtures.mkdir()
    for module, artifact in ((ROOT / "snowpipe-streaming-flink", "snowpipe-streaming-flink"),
                             (MODULE, "connector-benchmark")):
        jar = module / "target" / f"{artifact}-{identity['versions']['connector']}-tests.jar"
        shutil.copy2(jar, fixtures / jar.name)
    return inspect_runtime(destination)
