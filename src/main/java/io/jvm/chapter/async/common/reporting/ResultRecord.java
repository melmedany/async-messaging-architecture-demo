package io.jvm.chapter.async.common.reporting;

import io.jvm.chapter.async.common.model.Check;

import java.util.List;
import java.util.Map;

/**
 * One line of {@code results.jsonl}: the outcome of one criterion scenario on one broker.
 * {@code scenario} holds the criterion id (see {@code Criteria}); {@code metrics.measures} holds its measures.
 */
public record ResultRecord(
        String runId,
        String timestamp,
        String broker,
        String useCase,
        String scenario,
        String status,
        List<Check> checks,
        Map<String, Object> config,
        Map<String, Object> metrics) {

    public static final String PASSED = "PASSED";
    public static final String FAILED = "FAILED";
}
