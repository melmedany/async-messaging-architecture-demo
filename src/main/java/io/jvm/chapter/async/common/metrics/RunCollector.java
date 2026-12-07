package io.jvm.chapter.async.common.metrics;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The one metrics collector shared by all scenarios and both brokers.
 * Business outcomes are keyed by event id per service, so duplicates (repeated business processing) are detected
 * with an id set, while deliberate replays are counted separately.
 */
public final class RunCollector {

    public enum Outcome { UNIQUE, DUPLICATE, REPLAY }

    private volatile long startNanos = System.nanoTime();
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong failedAttempts = new AtomicLong();
    private final ConcurrentMap<String, ServiceStats> services = new ConcurrentSkipListMap<>();
    private final List<TimelinePoint> timeline = new ArrayList<>();
    private volatile long interruptedNanos = -1;
    private volatile double recoveryMs = Double.NaN;
    private volatile long maxDepth;

    /** Starts the processing window (call right before publishing). */
    public void start() {
        startNanos = System.nanoTime();
        synchronized (timeline) {
            timeline.clear();
        }
    }

    public void published() {
        published.incrementAndGet();
    }

    public void failedAttempt() {
        failedAttempts.incrementAndGet();
    }

    public Outcome processed(String service, String eventId, long createdNanos) {
        return processed(service, eventId, createdNanos, false);
    }

    public Outcome processed(String service, String eventId, long createdNanos, boolean replay) {
        long now = System.nanoTime();
        return services.computeIfAbsent(service, s -> new ServiceStats())
                .record(eventId, (now - createdNanos) / 1_000_000.0, replay, now);
    }

    /** Opens the recovery window, for example when a worker is stopped or Analytics goes down. */
    public void markInterruption() {
        interruptedNanos = System.nanoTime();
    }

    /** Ends the recovery window opened by {@link #markInterruption()}; only the first call counts. */
    public void markRecovered() {
        long begin = interruptedNanos;
        if (begin >= 0 && Double.isNaN(recoveryMs)) {
            recoveryMs = (System.nanoTime() - begin) / 1_000_000.0;
        }
    }

    /** Sets the recovery time directly, for example the catch-up time measured by the scenario. */
    public void recordRecoveryMs(double millis) {
        recoveryMs = millis;
    }

    public boolean recovered() {
        return !Double.isNaN(recoveryMs);
    }

    public void sampleDepth(long depth) {
        maxDepth = Math.max(maxDepth, depth);
        long t = (System.nanoTime() - startNanos) / 1_000_000;
        synchronized (timeline) {
            timeline.add(new TimelinePoint(t, depth));
        }
    }

    public long publishedCount() {
        return published.get();
    }

    public long failedCount() {
        return failedAttempts.get();
    }

    public long uniqueCount(String service) {
        ServiceStats s = services.get(service);
        return s == null ? 0 : s.unique();
    }

    public long duplicateCount(String service) {
        ServiceStats s = services.get(service);
        return s == null ? 0 : s.duplicates();
    }

    public long replayCount(String service) {
        ServiceStats s = services.get(service);
        return s == null ? 0 : s.replays();
    }

    public long totalUnique() {
        return services.values().stream().mapToLong(ServiceStats::unique).sum();
    }

    public long totalDuplicates() {
        return services.values().stream().mapToLong(ServiceStats::duplicates).sum();
    }

    public long totalReplays() {
        return services.values().stream().mapToLong(ServiceStats::replays).sum();
    }

    public Set<String> uniqueIds(String service) {
        ServiceStats s = services.get(service);
        return s == null ? Set.of() : s.ids();
    }

    public double recoveryMs() {
        return recoveryMs;
    }

    public List<TimelinePoint> timeline() {
        synchronized (timeline) {
            return List.copyOf(timeline);
        }
    }

    /** Result-record metrics. All keys are always present, so every scenario has the same JSON shape. */
    public Map<String, Object> snapshot() {
        List<Double> latencies = new ArrayList<>();
        long lastNanos = startNanos;
        for (ServiceStats s : services.values()) {
            latencies.addAll(s.latencies());
            lastNanos = Math.max(lastNanos, s.lastNanos());
        }
        double durationMs = Math.max(0, (lastNanos - startNanos) / 1_000_000.0);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("published", published.get());
        m.put("processed", totalUnique());
        m.put("failed", failedAttempts.get());
        m.put("duplicates", totalDuplicates());
        m.put("replayed", totalReplays());
        m.put("durationMs", Stats.round(durationMs));
        m.put("avgLatencyMs", Stats.round(Stats.average(latencies)));
        m.put("p95LatencyMs", Stats.round(Stats.percentile(latencies, 95)));
        m.put("maxLatencyMs", Stats.round(Stats.max(latencies)));
        m.put("recoveryMs", Stats.round(Double.isNaN(recoveryMs) ? 0 : recoveryMs));
        m.put("maxDepth", maxDepth);
        return m;
    }

    private static final class ServiceStats {
        private final Set<String> ids = new HashSet<>();
        private final List<Double> latencies = new ArrayList<>();
        private long duplicates;
        private long replays;
        private long lastNanos;

        synchronized Outcome record(String eventId, double latencyMs, boolean replay, long nowNanos) {
            lastNanos = Math.max(lastNanos, nowNanos);
            if (replay) {
                replays++;
                return Outcome.REPLAY;
            }
            if (!ids.add(eventId)) {
                duplicates++;
                return Outcome.DUPLICATE;
            }
            latencies.add(latencyMs);
            return Outcome.UNIQUE;
        }

        synchronized long unique() {
            return ids.size();
        }

        synchronized long duplicates() {
            return duplicates;
        }

        synchronized long replays() {
            return replays;
        }

        synchronized long lastNanos() {
            return lastNanos;
        }

        synchronized Set<String> ids() {
            return new HashSet<>(ids);
        }

        synchronized List<Double> latencies() {
            return new ArrayList<>(latencies);
        }
    }
}
