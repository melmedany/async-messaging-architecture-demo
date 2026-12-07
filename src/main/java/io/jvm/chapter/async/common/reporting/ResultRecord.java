package io.jvm.chapter.async.common.reporting;

import io.jvm.chapter.async.common.metrics.TimelinePoint;
import io.jvm.chapter.async.common.model.Check;

import java.util.List;
import java.util.Map;

/** One line of {@code results.jsonl}: the outcome of one scenario run on one broker. */
public record ResultRecord(
        String runId,
        String timestamp,
        String broker,
        String useCase,
        String scenario,
        String status,
        List<Check> checks,
        Map<String, Object> config,
        Map<String, Object> metrics,
        List<TimelinePoint> timeline) {

    public static final String PASSED = "PASSED";
    public static final String FAILED = "FAILED";
}
