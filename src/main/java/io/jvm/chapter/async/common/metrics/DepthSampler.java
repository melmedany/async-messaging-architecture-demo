package io.jvm.chapter.async.common.metrics;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Samples queue depth or consumer lag into the collector timeline every 500 ms. */
public final class DepthSampler implements AutoCloseable {

    @FunctionalInterface
    public interface Probe {
        long depth() throws Exception;
    }

    private final ScheduledExecutorService executor;

    private DepthSampler(RunCollector collector, Probe probe, long periodMs) {
        executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "depth-sampler");
            t.setDaemon(true);
            return t;
        });
        executor.scheduleWithFixedDelay(() -> {
            try {
                collector.sampleDepth(probe.depth());
            } catch (Exception ignored) {
                // a failed sample is skipped; the next tick tries again
            }
        }, 0, periodMs, TimeUnit.MILLISECONDS);
    }

    public static DepthSampler start(RunCollector collector, Probe probe) {
        return new DepthSampler(collector, probe, 500);
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
