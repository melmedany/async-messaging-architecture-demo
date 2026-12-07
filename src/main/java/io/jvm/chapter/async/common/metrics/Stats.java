package io.jvm.chapter.async.common.metrics;

import java.util.Collection;

/** Exact statistics over recorded values. */
public final class Stats {

    private Stats() {
    }

    /** Nearest-rank percentile: the smallest value such that at least p percent of the values are less or equal. */
    public static double percentile(Collection<Double> values, double p) {
        if (values.isEmpty()) {
            return 0;
        }
        double[] sorted = values.stream().mapToDouble(Double::doubleValue).sorted().toArray();
        int rank = (int) Math.ceil(p / 100.0 * sorted.length);
        return sorted[Math.min(sorted.length, Math.max(1, rank)) - 1];
    }

    public static double average(Collection<Double> values) {
        return values.stream().mapToDouble(Double::doubleValue).average().orElse(0);
    }

    public static double max(Collection<Double> values) {
        return values.stream().mapToDouble(Double::doubleValue).max().orElse(0);
    }

    public static double round(double value) {
        return Math.round(value * 1000.0) / 1000.0;
    }
}
