package io.jvm.chapter.async.dashboard;

import io.jvm.chapter.async.common.reporting.ResultRecord;
import io.jvm.chapter.async.common.reporting.ResultStore;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Serves the stored runs to the dashboard: the latest run per use case, criterion and broker, plus the full history. */
@RestController
public class DashboardController {

    private final ResultStore store;

    public DashboardController(ResultStore store) {
        this.store = store;
    }

    @GetMapping("/api/results")
    public Map<String, Object> results() {
        List<ResultRecord> history = store.readAll();
        Map<String, ResultRecord> latest = new LinkedHashMap<>();
        for (ResultRecord record : history) {
            latest.put(record.useCase() + "|" + record.scenario() + "|" + record.broker(), record);
        }
        return Map.of("latest", List.copyOf(latest.values()), "history", history);
    }
}
