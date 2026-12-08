package io.jvm.chapter.async.common;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.metrics.Stats;
import io.jvm.chapter.async.common.model.BookingTask;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.Envelope;
import io.jvm.chapter.async.common.model.EventType;
import io.jvm.chapter.async.common.model.RideEvent;
import io.jvm.chapter.async.common.model.TaskType;
import io.jvm.chapter.async.common.workload.HotelWorkload;
import io.jvm.chapter.async.common.workload.RideWorkload;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class StatsAndCollectorTest {

    @Test
    void p95UsesNearestRankOnExactValues() {
        List<Double> values = new ArrayList<>();
        for (int i = 100; i >= 1; i--) {
            values.add((double) i);
        }
        assertThat(Stats.percentile(values, 95)).isEqualTo(95.0);
        assertThat(Stats.percentile(List.of(7.0), 95)).isEqualTo(7.0);
        assertThat(Stats.percentile(List.of(1.0, 2.0, 3.0, 4.0), 95)).isEqualTo(4.0);
        assertThat(Stats.percentile(List.of(), 95)).isZero();
        assertThat(Stats.average(List.of(1.0, 2.0, 6.0))).isEqualTo(3.0);
    }

    @Test
    void duplicatesAreCountedPerService() {
        RunCollector c = new RunCollector();
        long now = System.nanoTime();
        assertThat(c.processed("analytics", "e1", now)).isEqualTo(RunCollector.Outcome.UNIQUE);
        assertThat(c.processed("analytics", "e1", now)).isEqualTo(RunCollector.Outcome.DUPLICATE);
        assertThat(c.processed("matching", "e1", now)).isEqualTo(RunCollector.Outcome.UNIQUE);

        assertThat(c.uniqueCount("analytics")).isEqualTo(1);
        assertThat(c.duplicateCount("analytics")).isEqualTo(1);
        assertThat(c.totalUnique()).isEqualTo(2);
        assertThat(c.totalDuplicates()).isEqualTo(1);
        assertThat(c.uniqueIds("analytics")).containsExactly("e1");
    }

    @Test
    @SuppressWarnings("unchecked")
    void measuresAreStoredInTheSnapshot() {
        RunCollector c = new RunCollector();
        assertThat(c.snapshot().keySet()).containsExactly("published", "processed", "duplicates", "measures");
        assertThat((Map<String, Double>) c.snapshot().get("measures")).isEmpty();

        c.start();
        c.published();
        c.processed("svc", "a", System.nanoTime());
        c.measure(Criteria.RECOVERY_MS, 1200.12345);
        c.measure(Criteria.TOTAL_MS, 5000);
        c.measure(Criteria.TOTAL_MS, 5100);

        assertThat(c.snapshot()).containsEntry("published", 1L).containsEntry("processed", 1L);
        assertThat((Map<String, Double>) c.snapshot().get("measures"))
                .containsExactly(Map.entry("recoveryMs", 1200.123), Map.entry("totalMs", 5100.0));
        assertThat(c.durationMs()).isGreaterThanOrEqualTo(0);
        assertThat(c.p95LatencyMs()).isGreaterThanOrEqualTo(c.avgLatencyMs() - 1e-9);
    }

    @Test
    void everyCriterionNamesItsMeasuresOnce() {
        assertThat(Criteria.ids()).containsExactly("routing", "retention", "consumption", "throughput", "scaling");
        assertThat(Criteria.all()).allSatisfy(c -> {
            assertThat(c.measures()).isNotEmpty().doesNotHaveDuplicates();
            assertThat(c.unit()).isIn("messages", "ms");
        });
        assertThat(Criteria.find("routing").orElseThrow().measures()).containsExactly("needed", "received", "discarded");
        assertThat(Criteria.find("scaling").orElseThrow().measures()).containsExactly("oneMs", "threeMs");
        assertThat(Criteria.find("nope")).isEmpty();
    }

    @Test
    void envelopeRoundTripsAsJson() {
        Envelope e = Envelope.create("routing", "booking-3-PROCESS_PAYMENT", "PROCESS_PAYMENT", 8);
        Envelope back = Envelope.fromJson(e.toJson());
        assertThat(back).isEqualTo(e);
        assertThat(back.payload()).hasSize(8);
    }

    @Test
    void workloadSizesFollowTheCriteriaTable() {
        HotelWorkload h = HotelWorkload.defaults();
        assertThat(h.routingTasks()).isEqualTo(90);
        assertThat(h.throughputTasks()).isEqualTo(600);
        assertThat(h.workers()).isEqualTo(3);
        assertThat(h.routingTasks() % TaskType.values().length).isZero();
        assertThat(BookingTask.allFor(h.routingTasks() / 3)).hasSize(90);

        BookingTask task = new BookingTask(7, TaskType.PROCESS_PAYMENT);
        assertThat(BookingTask.from(task.toEnvelope("routing", 0))).isEqualTo(task);

        RideWorkload r = RideWorkload.defaults();
        assertThat(r.throughputEvents()).isEqualTo(1000);
        assertThat(r.services()).isEqualTo(3);
        assertThat(r.stopAfterEvents(r.consumptionEvents())).isEqualTo(45);
        assertThat(EventType.values()).hasSize(3);
        assertThat(RideEvent.of(7).type()).isEqualTo(RideEvent.of(4).type());
        assertThat(RideEvent.of(7).eventId()).isEqualTo("ride-7");
    }
}
