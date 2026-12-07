package io.jvm.chapter.async.common.model;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.narration.Narrator;

import java.util.LinkedHashMap;
import java.util.Map;

/** What a scenario needs for one run: the collector, the narrator, an optional message count and a writable config. */
public final class RunContext {

    private final Integer messages;
    private final RunCollector collector;
    private final Narrator narrator;
    private final Map<String, Object> config = new LinkedHashMap<>();

    public RunContext(Integer messages, RunCollector collector, Narrator narrator) {
        this.messages = messages;
        this.collector = collector;
        this.narrator = narrator;
    }

    public RunCollector collector() {
        return collector;
    }

    public Narrator narrator() {
        return narrator;
    }

    /** Settings recorded in the result line. */
    public Map<String, Object> config() {
        return config;
    }

    /** The {@code --messages} override if given, otherwise {@code defaultCount}. */
    public int messagesOr(int defaultCount) {
        return messages == null ? defaultCount : messages;
    }
}
