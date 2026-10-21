"""Bounded, disk-backed independent oracle for capacity snapshots (no Snowflake imports)."""

import hashlib
import json
from pathlib import Path
import sqlite3
from contextlib import closing

MAX_EVENTS = 2_000_000
MAX_RATE = 2_147_483_647  # Java signed-int input representation, not a throughput limit.
MAX_BYTES = 2 * 1024 * 1024 * 1024
PAGE_ROWS = 128
ARTIFACT_BYTES = 1024 * 1024


def validate_workload(work):
    bounds = {"rate": (1, MAX_RATE), "payload_bytes": (32, 4096), "warmup": (0, 60),
              "duration": (1, 300), "checkpoint": (1, 180), "seed": (0, 2147483647),
              "partitions": (1, 16), "workers": (1, 4)}
    if set(work) - {"max_records", "max_payload_bytes"} != set(bounds) | {"profile", "skew"}:
        raise ValueError("Unexpected workload fields")
    for name, (low, high) in bounds.items():
        if type(work[name]) is not int or not low <= work[name] <= high:
            raise ValueError("Workload bound exceeded: " + name)
    if work["workers"] not in (1, 2, 4) or work["partitions"] < work["workers"]:
        raise ValueError("Each worker needs a partition and writer")
    if work["profile"] not in ("steady", "burst") or work["skew"] not in ("uniform", "hot"):
        raise ValueError("Unsupported profile")
    for name, maximum in (("max_records", MAX_EVENTS), ("max_payload_bytes", MAX_BYTES)):
        value = work.get(name, maximum)
        if type(value) is not int or not 1 <= value <= maximum:
            raise ValueError("Invalid data budget: " + name)
    events = min(work["rate"] * (work["warmup"] + work["duration"]),
                 work.get("max_records", MAX_EVENTS),
                 work.get("max_payload_bytes", MAX_BYTES) // work["payload_bytes"],
                 MAX_BYTES // (3 * (work["payload_bytes"] + 256)))
    if events < 1:
        raise ValueError("Data budget cannot admit one row")
    if len(range(work["checkpoint"], work["warmup"] + work["duration"], work["checkpoint"])) > 60:
        raise ValueError("Too many checkpoint boundaries")
    return events


def demand_budget(work):
    admitted = validate_workload(work)
    requested = work["rate"] * (work["warmup"] + work["duration"])
    limits = {"RECORD_BUDGET": work.get("max_records", MAX_EVENTS),
              "PAYLOAD_BUDGET": work.get("max_payload_bytes", MAX_BYTES) // work["payload_bytes"],
              "EXPORT_BUDGET": MAX_BYTES // (3 * (work["payload_bytes"] + 256))}
    return dict(requestedEvents=requested, admissibleEvents=admitted,
                plannedPayloadBytes=admitted * work["payload_bytes"],
                bindingBudgets=[name for name, value in limits.items() if value == admitted and admitted < requested])


def expected(work):
    """Independent cursor routing, not the Java serializer's index arithmetic."""
    events = validate_workload(work)
    uniform = 0
    tail = 1
    block = 0
    for index in range(events):
        partition = uniform
        if work["skew"] == "hot":
            partition = 0
            if work["partitions"] > 1 and block >= 8:
                partition = tail
                tail = tail + 1 if tail + 1 < work["partitions"] else 1
        prefix = f"seed={work['seed']};event={index};"
        payload = prefix + "x" * (work["payload_bytes"] - len(prefix))
        yield (f"event-{index}", f"p{partition}", index, hashlib.sha256(payload.encode()).hexdigest())
        block = (block + 1) % 10
        uniform = (uniform + 1) % work["partitions"]


def write_json(path, value):
    data = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    if len(data) > ARTIFACT_BYTES:
        raise ValueError("Artifact exceeds 1 MiB")
    with Path(path).open("xb") as stream:
        stream.write(data)
    Path(path).chmod(0o600)


def read_json(path):
    with Path(path).open("rb") as stream:
        data = stream.read(ARTIFACT_BYTES + 1)
    if len(data) > ARTIFACT_BYTES:
        raise ValueError("Artifact exceeds 1 MiB")
    return json.loads(data)


def prepare_truth(path, work):
    path = Path(path)
    if path.exists():
        raise ValueError("Truth already exists; never resubmit")
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA cache_size=-4096")
        db.execute("CREATE TABLE expected (id TEXT PRIMARY KEY, partition TEXT, offset INTEGER, digest TEXT)")
        db.executemany("INSERT INTO expected VALUES (?,?,?,?)", expected(work))
        db.commit()
    path.chmod(0o600)
    return file_digest(path)


def file_digest(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for data in iter(lambda: stream.read(65536), b""):
            digest.update(data)
    return digest.hexdigest()


def export_snapshot(cursor, folder, metadata, event_count):
    """One query cursor, bounded fetches; no OFFSET pagination or repeated-query snapshot drift."""
    folder = Path(folder)
    folder.mkdir(mode=0o700)
    rows = 0
    size = 0
    parts = []
    cap = event_count * 3
    while True:
        batch = cursor.fetchmany(PAGE_ROWS)
        if not batch:
            break
        normalized = []
        for row in batch:
            if len(row) != 5 or not all(isinstance(row[i], str) for i in (0, 1, 2, 4)):
                raise ValueError("Invalid snapshot shape")
            offset = row[3]
            if isinstance(offset, bool) or int(offset) != offset or not 0 <= offset <= 9223372036854775807:
                raise ValueError("Invalid exact source offset")
            normalized.append([row[0], row[1], row[2], int(offset), row[4]])
        rows += len(batch)
        if rows > cap:
            raise ValueError("Snapshot overflow; incomplete")
        data = json.dumps(normalized, separators=(",", ":")).encode()
        size += len(data)
        if len(data) > ARTIFACT_BYTES or size > MAX_BYTES:
            raise ValueError("Snapshot byte budget exceeded")
        name = f"part-{len(parts):05d}.json"
        with (folder / name).open("xb") as stream:
            stream.write(data)
        (folder / name).chmod(0o600)
        parts.append({"name": name, "sha256": hashlib.sha256(data).hexdigest(), "rows": len(batch)})
    # The index is chunked too; at most 3*MAX_EVENTS/PAGE_ROWS pages, never one huge JSON artifact.
    index_parts = []
    for offset in range(0, len(parts), 1000):
        name = f"index-{len(index_parts):03d}.json"
        write_json(folder / name, parts[offset:offset + 1000])
        index_parts.append(name)
    write_json(folder / "snapshot.json", metadata | {"complete": True, "rows": rows, "bytes": size,
                                                    "pages": len(parts), "indexes": index_parts})


def snapshot_rows(folder, events):
    folder = Path(folder)
    info = read_json(folder / "snapshot.json")
    if info.get("complete") is not True or not 0 <= info["rows"] <= events * 3:
        raise ValueError("Incomplete or overflowing snapshot")
    max_pages = (events * 3 + PAGE_ROWS - 1) // PAGE_ROWS
    if info["pages"] > max_pages or len(info["indexes"]) > (max_pages + 999) // 1000:
        raise ValueError("Index bound exceeded")
    count = size = pages = 0
    for ordinal, name in enumerate(info["indexes"]):
        if name != f"index-{ordinal:03d}.json":
            raise ValueError("Unsafe index name")
        index = read_json(folder / name)
        if not isinstance(index, list) or len(index) > 1000:
            raise ValueError("Invalid index")
        for part in index:
            if part["name"] != f"part-{pages:05d}.json" or pages >= max_pages:
                raise ValueError("Unsafe/reordered page")
            path = folder / part["name"]
            batch = read_json(path)
            if file_digest(path) != part["sha256"] or not 1 <= len(batch) <= PAGE_ROWS or len(batch) != part["rows"]:
                raise ValueError("Page integrity failure")
            size += path.stat().st_size
            count += len(batch)
            pages += 1
            if count > events * 3 or size > MAX_BYTES:
                raise ValueError("Export bounds exceeded")
            yield from batch
    if (count, size, pages) != (info["rows"], info["bytes"], info["pages"]):
        raise ValueError("Incomplete export index")


def verify(truth_path, work, run_id, snapshots, scratch, submitted_count=None):
    """Read all observations, including duplicates/foreign rows; no count-only shortcuts."""
    events = validate_workload(work)
    if submitted_count is not None and (type(submitted_count) is not int or not 0 <= submitted_count <= events):
        raise ValueError("Invalid submitted prefix count")
    with closing(sqlite3.connect(f"file:{Path(truth_path).resolve()}?mode=ro", uri=True)) as truth:
        saved = truth.execute("SELECT id,partition,offset,digest FROM expected ORDER BY offset")
        for row in expected(work):
            if saved.fetchone() != row:
                raise ValueError("Persisted source truth changed")
        if saved.fetchone() is not None:
            raise ValueError("Extra source truth")
        with closing(sqlite3.connect(scratch)) as seen:
            seen.execute("PRAGMA cache_size=-4096")
            seen.execute("CREATE TABLE seen (sample INTEGER, id TEXT, PRIMARY KEY(sample,id))")
            reports = []
            submitted_reports = []
            for sample, folder in enumerate(snapshots):
                duplicates = mismatches = unexpected = observed = 0
                unsubmitted = submitted_matched = 0
                for row in snapshot_rows(folder, events):
                    observed += 1
                    if not isinstance(row, list) or len(row) != 5:
                        raise ValueError("Invalid row")
                    source = truth.execute("SELECT partition,offset,digest FROM expected WHERE id=?", (row[1],)).fetchone()
                    if row[0] != run_id or source is None:
                        unexpected += 1
                        continue
                    if submitted_count is not None and source[1] >= submitted_count:
                        unsubmitted += 1
                    if (type(row[3]) is not int or not isinstance(row[4], str)
                            or tuple((row[2], row[3], hashlib.sha256(row[4].encode()).hexdigest())) != source):
                        mismatches += 1
                        continue
                    inserted = seen.execute("INSERT OR IGNORE INTO seen VALUES (?,?)", (sample, row[1])).rowcount
                    duplicates += 1 - inserted
                    if submitted_count is not None and source[1] < submitted_count:
                        submitted_matched += inserted
                matched = seen.execute("SELECT COUNT(*) FROM seen WHERE sample=?", (sample,)).fetchone()[0]
                reports.append({"observed": observed, "matched": matched, "missing": events - matched,
                                "duplicates": duplicates, "unexpected": unexpected, "corrupt": mismatches})
                if submitted_count is not None:
                    submitted_reports.append({"matched": submitted_matched, "missing": submitted_count - submitted_matched,
                                              "unsubmittedRows": unsubmitted, "corrupt": mismatches,
                                              "unexpected": unexpected, "duplicates": duplicates})
            late = seen.execute("SELECT COUNT(*) FROM seen WHERE sample=1 AND id NOT IN "
                                "(SELECT id FROM seen WHERE sample=0)").fetchone()[0]
    matches = len(reports) == 2 and reports[-1]["missing"] == 0 and all(
        item["unexpected"] == item["corrupt"] == 0 for item in reports)
    result = {"snapshotReconciliation": "MATCH" if matches else "FAIL", "expectedEvents": events,
            "demandBudget": demand_budget(work),
            "samples": reports, "lateEvents": late, "deliveryQualification": "INCONCLUSIVE",
            "rejectionEvidence": "UNKNOWN", "serviceQuiescence": "UNKNOWN"}
    if submitted_count is not None:
        submitted_ok = len(submitted_reports) == 2 and submitted_reports[-1]["missing"] == 0 and all(
            item["unsubmittedRows"] == item["corrupt"] == item["unexpected"] == 0 for item in submitted_reports)
        result["submittedDelivery"] = {"state": "MATCH" if submitted_ok else "FAIL", "submittedEvents": submitted_count,
                                       "unofferedPlannedEvents": events - submitted_count, "samples": submitted_reports}
    return result
