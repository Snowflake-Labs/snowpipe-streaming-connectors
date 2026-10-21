"""Independent throughput diagnostics from bounded completion buckets, not acceptance criteria."""
import capacity_evidence as evidence

def evaluate(work, counts, emitted, post_window, late_events, max_lateness, stage="SOURCE_COLLECT_RETURN", last_completed=0):
    rate, warmup, duration = work["rate"], work["warmup"], work["duration"]
    planned = rate * (warmup + duration)
    cap = min(planned, work.get("max_records", evidence.MAX_EVENTS),
              work.get("max_payload_bytes", evidence.MAX_BYTES) // work.get("payload_bytes", 256),
              evidence.MAX_BYTES // (3 * (work.get("payload_bytes", 256) + 256)))
    if (len(counts) != warmup + duration or any(type(count) is not int or count < 0 for count in counts)
            or any(type(value) is not int or value < 0 for value in (emitted, post_window, late_events, max_lateness))
            or sum(counts) + post_window != emitted or emitted > cap or late_events > emitted):
        raise ValueError("Invalid completion buckets/counts")
    cumulative = previous_cohort = 0
    cohort, backlog = [], []
    for second, count in enumerate(counts):
        cumulative += count
        if cumulative > (second + 1) * rate:
            raise ValueError("Completion precedes scheduled demand")
        current_cohort = max(0, cumulative - warmup * rate)
        cohort.append(current_cohort - previous_cohort)
        previous_cohort = current_cohort
        if second >= warmup:
            deficit = max(0, (second + 1) * rate - cumulative)
            backlog.append(deficit)
    measured = sum(cohort[warmup:])
    censored = cap < planned and emitted == cap and last_completed < (warmup + duration) * 10**9
    return dict(stage=stage, clock="MONOTONIC_SOURCE_EPOCH_SAME_LINUX_KERNEL",
                intervalStartNanos=warmup * 10**9, intervalEndExclusiveNanos=(warmup + duration) * 10**9,
                denominatorSeconds=duration, cohort="EXCLUDE_WARMUP_IDENTITIES_AND_POST_WINDOW_COMPLETIONS",
                collectedPerSecond=counts, measurementCohortPerSecond=cohort,
                measurementBacklogAtSecondEnd=backlog, plannedEvents=cap, requestedEvents=planned,
                lastCompletedElapsedNanos=last_completed, budgetCensored=censored,
                stopReason="DATA_BUDGET" if censored else "OFFERING_TIME",
                observedIntakeSeconds=last_completed / 1e9 if censored else warmup + duration,
                emittedEvents=emitted, inWindowEmittedEvents=sum(counts), postWindowEmittedEvents=post_window,
                plannedMeasurementEvents=rate * duration, measuredEmittedEvents=measured,
                measuredEmittedRowsPerSecond=None if censored else measured / duration, lateBeyondIntervalEvents=late_events,
                maxCompletionLatenessNanos=max_lateness,
                fullDemandCollectedInWindow=sum(counts) == planned and post_window == 0,
                loadAttainment="BUDGET_CENSORED" if censored else "ATTAINED" if sum(counts) == planned and post_window == 0 else "UNDERDELIVERED")


def verify(work, report, stage="SOURCE_COLLECT_RETURN"):
    recomputed = evaluate(work, report["collectedPerSecond"], report["emittedEvents"],
                          report["postWindowEmittedEvents"], report["lateBeyondIntervalEvents"],
                          report["maxCompletionLatenessNanos"], stage, report["lastCompletedElapsedNanos"])
    if recomputed != report:
        raise ValueError("Load screen disagrees with independent recomputation")
    return recomputed
