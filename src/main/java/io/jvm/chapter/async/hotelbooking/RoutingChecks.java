package io.jvm.chapter.async.hotelbooking;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.TaskType;

import java.util.ArrayList;
import java.util.List;

/** The outcome checks of the routing criterion; identical for both brokers, so the same test is applied to each. */
final class RoutingChecks {

    private RoutingChecks() {
    }

    static List<Check> of(int bookings, RunCollector collector, long received, long expectedReceived) {
        List<Check> checks = new ArrayList<>();
        for (TaskType type : TaskType.values()) {
            checks.add(Check.of("handler " + type + " got exactly its own type",
                    collector.uniqueIds(type.name()).equals(HotelRun.expectedIds(bookings, type)),
                    collector.uniqueCount(type.name()) + " of " + bookings + " tasks"));
        }
        checks.add(Check.of("no task handled twice", collector.totalDuplicates() == 0,
                collector.totalDuplicates() + " duplicates"));
        checks.add(Check.equal("messages received", expectedReceived, received));
        return checks;
    }
}
