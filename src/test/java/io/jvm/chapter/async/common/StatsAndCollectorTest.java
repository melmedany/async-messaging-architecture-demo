package io.jvm.chapter.async.common;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.metrics.Stats;
import io.jvm.chapter.async.common.model.BookingTask;
import io.jvm.chapter.async.common.model.Envelope;
import io.jvm.chapter.async.common.model.RideEvent;
import io.jvm.chapter.async.common.model.TaskType;
import io.jvm.chapter.async.common.workload.HotelWorkload;
import io.jvm.chapter.async.common.workload.RideWorkload;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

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
        assertThat(Stats.max(List.of(1.0, 9.0, 6.0))).isEqualTo(9.0);
    }

    @Test
    void duplicatesAndReplaysAreCountedSeparately() {
        RunCollector c = new RunCollector();
        long now = System.nanoTime();
        assertThat(c.processed("analytics", "e1", now)).isEqualTo(RunCollector.Outcome.UNIQUE);
        assertThat(c.processed("analytics", "e1", now)).isEqualTo(RunCollector.Outcome.DUPLICATE);
        assertThat(c.processed("analytics", "e1", now, true)).isEqualTo(RunCollector.Outcome.REPLAY);
        assertThat(c.processed("matching", "e1", now)).isEqualTo(RunCollector.Outcome.UNIQUE);

        assertThat(c.uniqueCount("analytics")).isEqualTo(1);
        assertThat(c.duplicateCount("analytics")).isEqualTo(1);
        assertThat(c.replayCount("analytics")).isEqualTo(1);
        assertThat(c.totalUnique()).isEqualTo(2);
        assertThat(c.uniqueIds("analytics")).containsExactly("e1");
    }

    @Test
    void snapshotAlwaysHasTheSameKeys() {
        RunCollector empty = new RunCollector();
        RunCollector filled = new RunCollector();
        filled.start();
        filled.published();
        filled.failedAttempt();
        filled.processed("svc", "a", System.nanoTime());
        filled.sampleDepth(5);
        filled.recordRecoveryMs(1200);

        assertThat(filled.snapshot().keySet()).containsExactly("published", "processed", "failed", "duplicates",
                "replayed", "durationMs", "avgLatencyMs", "p95LatencyMs", "maxLatencyMs", "recoveryMs", "maxDepth");
        assertThat(empty.snapshot().keySet()).isEqualTo(filled.snapshot().keySet());
        assertThat(filled.snapshot()).containsEntry("published", 1L).containsEntry("failed", 1L)
                .containsEntry("processed", 1L).containsEntry("recoveryMs", 1200.0).containsEntry("maxDepth", 5L);
        assertThat(empty.snapshot()).containsEntry("recoveryMs", 0.0);
    }

    @Test
    void recoveryIsMeasuredFromInterruptionToFirstRecovery() throws Exception {
        RunCollector c = new RunCollector();
        c.markRecovered();
        assertThat(c.recovered()).isFalse();
        c.markInterruption();
        Thread.sleep(20);
        c.markRecovered();
        double first = c.recoveryMs();
        c.markRecovered();
        assertThat(c.recovered()).isTrue();
        assertThat(first).isGreaterThanOrEqualTo(20.0);
        assertThat(c.recoveryMs()).isEqualTo(first);
    }

    @Test
    void envelopeRoundTripsAsJson() {
        Envelope e = Envelope.create("A", "booking-3-PROCESS_PAYMENT", "PROCESS_PAYMENT", 8);
        Envelope back = Envelope.fromJson(e.toJson());
        assertThat(back).isEqualTo(e);
        assertThat(back.payload()).hasSize(8);
    }

    @Test
    void hotelWorkloadFailureRuleIsDeterministic() {
        HotelWorkload w = HotelWorkload.defaults();
        assertThat(w.tasks()).isEqualTo(90);
        assertThat(w.expectedFailures()).isEqualTo(3);
        assertThat(BookingTask.allFor(w.bookings()).stream().filter(w::failsOnFirstAttempt))
                .extracting(BookingTask::bookingId).containsExactly(10, 20, 30);
        assertThat(BookingTask.allFor(w.bookings()).stream().filter(w::isInterruptionTask)).hasSize(1);

        BookingTask task = new BookingTask(7, TaskType.PROCESS_PAYMENT);
        assertThat(BookingTask.from(task.toEnvelope("A", 0))).isEqualTo(task);
        assertThat(w.withBookings(10).expectedFailures()).isEqualTo(1);
    }

    @Test
    void rideWorkloadStopsAnalyticsAtThirtyPercent() {
        RideWorkload w = RideWorkload.defaults();
        assertThat(w.stopAfterEvents()).isEqualTo(90);
        assertThat(w.withEvents(40).stopAfterEvents()).isEqualTo(12);
        assertThat(w.withEvents(5).replayCount()).isEqualTo(5);
        assertThat(RideEvent.of(7).type()).isEqualTo(RideEvent.of(2).type());
        assertThat(RideEvent.of(7).eventId()).isEqualTo("ride-7");
    }
}
