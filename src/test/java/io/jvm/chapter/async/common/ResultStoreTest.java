package io.jvm.chapter.async.common;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.reporting.ResultRecord;
import io.jvm.chapter.async.common.reporting.ResultStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

public class ResultStoreTest {

    @TempDir
    Path dir;

    public static ResultRecord record(String useCase, String broker, String runId) {
        return record(useCase, "routing", broker, runId);
    }

    public static ResultRecord record(String useCase, String criterion, String broker, String runId) {
        RunCollector collector = new RunCollector();
        collector.published();
        collector.measure("needed", 90);
        return new ResultRecord(runId, "2026-01-01T00:00:00Z", broker, useCase, criterion, ResultRecord.PASSED,
                List.of(Check.of("c", true, "d")), Map.of("messages", 90), collector.snapshot());
    }

    @Test
    void appendAndReadRoundTrip() {
        ResultStore store = new ResultStore(dir.resolve("out/results.jsonl"));
        assertThat(store.readAll()).isEmpty();

        ResultRecord r = record("hotel", "rabbitmq", "run-1");
        store.append(r);
        store.append(record("ride", "kafka", "run-2"));

        List<ResultRecord> read = store.readAll();
        assertThat(read).hasSize(2);
        ResultRecord back = read.get(0);
        assertThat(back.runId()).isEqualTo("run-1");
        assertThat(back.broker()).isEqualTo("rabbitmq");
        assertThat(back.useCase()).isEqualTo("hotel");
        assertThat(back.checks()).containsExactly(Check.of("c", true, "d"));
        assertThat(back.scenario()).isEqualTo("routing");
        assertThat(back.metrics().get("measures")).isEqualTo(Map.of("needed", 90.0));
        assertThat(back.metrics().keySet()).isEqualTo(r.metrics().keySet());
    }

    @Test
    void lineHasTheSpecifiedKeysAndOneLinePerRun() throws Exception {
        Path file = dir.resolve("results.jsonl");
        ResultStore store = new ResultStore(file);
        store.append(record("hotel", "kafka", "run-1"));
        store.append(record("hotel", "kafka", "run-2"));
        String first = Files.readAllLines(file).get(0);
        assertThat(first).startsWith("{\"runId\"").contains("\"broker\":\"kafka\"", "\"useCase\":\"hotel\"",
                "\"status\":\"PASSED\"", "\"checks\":[", "\"config\":{", "\"metrics\":{",
                "\"measures\":{\"needed\":90.0}");
        assertThat(file).content().hasLineCount(2);
    }

    @Test
    void unreadableLinesAreSkipped() throws Exception {
        Path file = dir.resolve("results.jsonl");
        ResultStore store = new ResultStore(file);
        store.append(record("hotel", "kafka", "run-1"));
        Files.writeString(file, "not json\n\n", StandardOpenOption.APPEND);
        store.append(record("ride", "kafka", "run-2"));
        assertThat(store.readAll()).extracting(ResultRecord::runId).containsExactly("run-1", "run-2");
    }
}
