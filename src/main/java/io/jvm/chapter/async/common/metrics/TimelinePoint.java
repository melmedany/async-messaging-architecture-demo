package io.jvm.chapter.async.common.metrics;

/** One queue depth or consumer lag sample; {@code t} is milliseconds since the scenario clock started. */
public record TimelinePoint(long t, long depth) {
}
