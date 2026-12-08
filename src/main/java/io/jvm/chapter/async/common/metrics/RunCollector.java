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
 * with an id set. Criterion results are stored with {@link #measure(String, double)}.
 */
public final class RunCollector {

    public enum Outcome { UNIQUE, DUPLICATE }

    private volatile long startNanos = System.nanoTime();
    private final AtomicLong published = new AtomicLong();
    private final ConcurrentMap<String, ServiceStats> services = new ConcurrentSkipListMap<>();
    private final Map<String, Double> measures = new LinkedHashMap<>();

    /** Starts the processing window (call right before publishing). */
    public void start() {
        startNanos = System.nanoTime();
    }

    public void published() {
        published.incrementAndGet();
    }

    public Outcome processed(String service, String eventId, long createdNanos) {
        long now = System.nanoTime();
        return services.computeIfAbsent(service, s -> new ServiceStats())
                .record(eventId, (now - createdNanos) / 1_000_000.0, now);
    }

    /** Stores one named criterion measure (see {@code Criteria}); a later value for the same name replaces it. */
    public void measure(String name, double value) {
        synchronized (measures) {
            measures.put(name, Stats.round(value));
        }
    }

    public Map<String, Double> measures() {
        synchronized (measures) {
            return new LinkedHashMap<>(measures);
        }
    }

    public long publishedCount() {
        return published.get();
    }

    public long uniqueCount(String service) {
        ServiceStats s = services.get(service);
        return s == null ? 0 : s.unique();
    }

    public long duplicateCount(String service) {
        ServiceStats s = services.get(service);
        return s == null ? 0 : s.duplicates();
    }

    public long totalUnique() {
        return services.values().stream().mapToLong(ServiceStats::unique).sum();
    }

    public long totalDuplicates() {
        return services.values().stream().mapToLong(ServiceStats::duplicates).sum();
    }

    public Set<String> uniqueIds(String service) {
        ServiceStats s = services.get(service);
        return s == null ? Set.of() : s.ids();
    }

    /** Milliseconds from {@link #start()} to the last processed message. */
    public double durationMs() {
        long last = startNanos;
        for (ServiceStats s : services.values()) {
            last = Math.max(last, s.lastNanos());
        }
        return Math.max(0, (last - startNanos) / 1_000_000.0);
    }

    public double avgLatencyMs() {
        return Stats.average(latencies());
    }

    public double p95LatencyMs() {
        return Stats.percentile(latencies(), 95);
    }

    private List<Double> latencies() {
        List<Double> all = new ArrayList<>();
        for (ServiceStats s : services.values()) {
            all.addAll(s.latencies());
        }
        return all;
    }

    /** Result-record metrics: the shared counters plus the criterion {@code measures}. */
    public Map<String, Object> snapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("published", published.get());
        m.put("processed", totalUnique());
        m.put("duplicates", totalDuplicates());
        m.put("measures", measures());
        return m;
    }

    private static final class ServiceStats {
        private final Set<String> ids = new HashSet<>();
        private final List<Double> latencies = new ArrayList<>();
        private long duplicates;
        private long lastNanos;

        synchronized Outcome record(String eventId, double latencyMs, long nowNanos) {
            lastNanos = Math.max(lastNanos, nowNanos);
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
