"""Independent throughput diagnostics from bounded completion buckets, not acceptance criteria."""

POLICY = {"id": "THROUGHPUT_DIAGNOSTICS_V2", "windowSeconds": 10,
          "minimumAttainmentPercent": 95, "backlogDemandSeconds": 1,
          "persistentBacklogSamples": 10, "sampleSeconds": 1,
          "heuristicsAreAcceptanceGates": False, "boundary": "HALF_OPEN_COMPLETION_TIME",
          "measurementCohort": "EXCLUDE_WARMUP_IDENTITIES"}


def evaluate(work, counts, emitted, post_window, late_events, max_lateness):
    rate, warmup, duration = work["rate"], work["warmup"], work["duration"]
    planned = rate * (warmup + duration)
    if (len(counts) != warmup + duration or any(type(count) is not int or count < 0 for count in counts)
            or any(type(value) is not int or value < 0 for value in (emitted, post_window, late_events, max_lateness))
            or sum(counts) + post_window != emitted or emitted > planned or late_events > emitted):
        raise ValueError("Invalid completion buckets/counts")
    cumulative = previous_cohort = streak = longest = 0
    cohort, backlog, windows = [], [], []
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
            streak = streak + 1 if deficit > rate else 0
            longest = max(longest, streak)
    for start in range(warmup, warmup + duration, 10):
        end = min(start + 10, warmup + duration)
        demand, actual = (end - start) * rate, sum(cohort[start:end])
        windows.append(dict(startSecond=start, endSecond=end, planned=demand, emitted=actual,
                            attainment=actual / demand, passed=actual * 100 >= demand * 95))
    attained = all(window["passed"] for window in windows)
    measured = sum(cohort[warmup:])
    return dict(policy=POLICY, collectedPerSecond=counts, measurementCohortPerSecond=cohort,
                measurementBacklogAtSecondEnd=backlog, windows=windows, plannedEvents=planned,
                emittedEvents=emitted, inWindowEmittedEvents=sum(counts), postWindowEmittedEvents=post_window,
                plannedMeasurementEvents=rate * duration, measuredEmittedEvents=measured,
                measuredEmittedRowsPerSecond=measured / duration, lateBeyondIntervalEvents=late_events,
                maxCompletionLatenessNanos=max_lateness, longestExcessBacklogSamples=longest,
                windowAttainmentPassed=attained, persistentBacklogPassed=longest < 10,
                fullDemandCollectedInWindow=sum(counts) == planned and post_window == 0,
                loadAttainment="ATTAINED" if sum(counts) == planned and post_window == 0 else "UNDERDELIVERED")


def verify(work, report):
    recomputed = evaluate(work, report["collectedPerSecond"], report["emittedEvents"],
                          report["postWindowEmittedEvents"], report["lateBeyondIntervalEvents"],
                          report["maxCompletionLatenessNanos"])
    if recomputed != report:
        raise ValueError("Load screen disagrees with independent recomputation")
    return recomputed
