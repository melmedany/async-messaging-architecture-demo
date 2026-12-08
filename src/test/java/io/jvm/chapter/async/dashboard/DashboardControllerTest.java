package io.jvm.chapter.async.dashboard;

import io.jvm.chapter.async.common.ResultStoreTest;
import io.jvm.chapter.async.common.reporting.ResultRecord;
import io.jvm.chapter.async.common.reporting.ResultStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DashboardControllerTest {

    @TempDir
    Path dir;

    @Test
    void emptyBeforeAnyRun() {
        Map<String, Object> body = new DashboardController(new ResultStore(dir.resolve("none.jsonl"))).results();
        assertThat((List<?>) body.get("latest")).isEmpty();
        assertThat((List<?>) body.get("history")).isEmpty();
    }

    @Test
    @SuppressWarnings("unchecked")
    void latestRunPerUseCaseCriterionAndBrokerIsKeptAndNothingIsOverwritten() {
        ResultStore store = new ResultStore(dir.resolve("results.jsonl"));
        store.append(ResultStoreTest.record("hotel", "rabbitmq", "h-r-1"));
        store.append(ResultStoreTest.record("hotel", "kafka", "h-k-1"));
        store.append(ResultStoreTest.record("ride", "rabbitmq", "r-r-1"));
        store.append(ResultStoreTest.record("ride", "kafka", "r-k-1"));
        store.append(ResultStoreTest.record("hotel", "kafka", "h-k-2"));
        store.append(ResultStoreTest.record("hotel", "scaling", "kafka", "h-k-scaling"));

        Map<String, Object> body = new DashboardController(store).results();
        List<ResultRecord> latest = (List<ResultRecord>) body.get("latest");
        assertThat(latest).extracting(ResultRecord::runId).containsExactlyInAnyOrder("h-r-1", "h-k-2", "r-r-1", "r-k-1", "h-k-scaling");
        assertThat((List<?>) body.get("history")).hasSize(6);
    }
}
