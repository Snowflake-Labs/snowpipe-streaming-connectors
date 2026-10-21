#!/usr/bin/env python3
"""Optional credential-free generator/serialization control; no campaign or live ingestion."""

import argparse
import json
import signal
import sys

import capacity_evidence as evidence
import capacity_live as live
import reconciliation_it as shared


def run(image):
    live.local_daemon()
    config = dict(account="org-account", host="org-account.snowflakecomputing.com",
                  user="USER", role="ROLE", database="DB", schema="PUBLIC", warehouse="WH")
    work = live.DEFAULT_WORK | dict(rate=20000, warmup=0, duration=50, partitions=4)
    spec = live.make_plan(config, work, image, "flink")
    folder = live.ROOT / ".integration-runs" / spec["runId"]
    folder.mkdir(mode=0o700, parents=True)
    evidence.write_json(folder / "plan.json", spec)
    live.launch(spec, evidence.file_digest(folder / "plan.json"), folder, b"unused-headroom-sentinel",
                coordinator_class="CapacityHeadroom", offline_probe=True)
    result = evidence.read_json(folder / "worker-0/headroom.json")
    if (not evidence.read_json(folder / "cleanup.json")["localComplete"]
            or not 0 < result["serialized"] == result["generated"] <= 1000000
            or result["payloadBytesChecksum"] != result["serialized"] * work["payload_bytes"]):
        raise ValueError("Generator headroom evidence invalid")
    elapsed = (result["lastCompletedNanos"] - result["startNanos"]) / 1e9
    if not 0 < elapsed <= 60:
        raise ValueError("Generator elapsed evidence invalid")
    return dict(runId=spec["runId"], records=result, observedRowsPerSecond=result["serialized"] / elapsed,
                elapsedSeconds=elapsed, rowCapReached=result["serialized"] == 1000000,
                scope="BOUNDED_UNPACED_GENERATOR_SERIALIZATION_NOT_SUSTAINED_OR_SDK_THROUGHPUT")


def main():
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, shared.request_termination)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(run(args.image), indent=2))
    except BaseException as error:
        print("Headroom control stopped: " + type(error).__name__, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
