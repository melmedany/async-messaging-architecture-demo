package io.jvm.chapter.async.common.model;

import java.util.List;

/**
 * A runnable demo scenario. Implementations are Spring beans that live on a use-case branch;
 * the runner discovers them, so no registration code changes between branches.
 */
public interface Scenario {

    /** The criterion id this scenario measures, one of {@link Criteria#ids()}. */
    String id();

    /** Use case key: {@code hotel} or {@code ride}. */
    String useCase();

    /** {@link Broker#RABBITMQ} or {@link Broker#KAFKA}. */
    String broker();

    /**
     * Runs the criterion on this scenario's own broker, stores its measures with {@code collector.measure(...)} and
     * returns its checks. Must honour thread interruption.
     */
    List<Check> run(RunContext ctx) throws Exception;
}
