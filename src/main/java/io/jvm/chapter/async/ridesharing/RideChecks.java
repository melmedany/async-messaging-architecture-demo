package io.jvm.chapter.async.ridesharing;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.RideService;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Outcome checks that are the same for both brokers, so the same test is applied to each. */
final class RideChecks {

    private RideChecks() {
    }

    /** Each service handled exactly the events it needs, each of them once. */
    static List<Check> routing(int events, RunCollector collector, long received, long expectedReceived) {
        List<Check> checks = new ArrayList<>();
        for (RideService service : RideService.values()) {
            checks.add(Check.of(service.label() + " got exactly its own event types",
                    collector.uniqueIds(service.id()).equals(RideRun.expectedIds(events, service)),
                    collector.uniqueCount(service.id()) + " of " + RideRun.expectedIds(events, service).size() + " events"));
        }
        checks.add(Check.of("no event handled twice", collector.totalDuplicates() == 0,
                collector.totalDuplicates() + " duplicates"));
        checks.add(Check.equal("messages received", expectedReceived, received));
        return checks;
    }

    /** Every service handled every event once. */
    static List<Check> everyServiceHandledEverything(int events, RunCollector collector) {
        List<Check> checks = new ArrayList<>();
        Set<String> all = RideRun.allIds(events);
        for (RideService service : RideService.values()) {
            checks.add(Check.of(service.label() + " handled every event", collector.uniqueIds(service.id()).equals(all),
                    collector.uniqueCount(service.id()) + " of " + events + " events"));
        }
        checks.add(Check.of("no event handled twice", collector.totalDuplicates() == 0,
                collector.totalDuplicates() + " duplicates"));
        return checks;
    }
}
