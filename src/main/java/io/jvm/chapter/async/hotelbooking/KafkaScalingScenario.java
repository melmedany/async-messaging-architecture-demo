package io.jvm.chapter.async.hotelbooking;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.RunContext;
import io.jvm.chapter.async.common.model.Scenario;
import io.jvm.chapter.async.common.workload.HotelWorkload;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Scaling on Kafka: the same burst is processed by one consumer and then by three consumers of one group. The
 * topic has three partitions, so three is the most that can work in parallel.
 */
@Component
public class KafkaScalingScenario implements Scenario {

    private final String bootstrapServers;

    public KafkaScalingScenario(@Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    @Override
    public String id() {
        return Criteria.SCALING;
    }

    @Override
    public String useCase() {
        return HotelRun.USE_CASE;
    }

    @Override
    public String broker() {
        return Broker.KAFKA;
    }

    @Override
    public List<Check> run(RunContext ctx) throws Exception {
        HotelWorkload w = HotelWorkload.defaults();
        int tasks = HotelRun.bookings(ctx.messagesOr(w.throughputTasks())) * 3;
        RunCollector collector = ctx.collector();
        ctx.config().put("tasks", tasks);
        ctx.config().put("workers", w.workers());
        ctx.config().put("delayMs", w.delayMs());

        RunCollector one = new RunCollector();
        ctx.narrator().say(tasks + " tasks with 1 worker");
        KafkaHotelSupport.burst(one, bootstrapServers, "hotel-scaling-one", id(), tasks, 1, w);
        RunCollector three = collector;
        ctx.narrator().say(tasks + " tasks with " + w.workers() + " workers");
        KafkaHotelSupport.burst(three, bootstrapServers, "hotel-scaling-three", id(), tasks, w.workers(), w);

        collector.measure(Criteria.ONE_MS, one.durationMs());
        collector.measure(Criteria.THREE_MS, three.durationMs());
        ctx.narrator().say("1 worker " + Math.round(one.durationMs()) + " ms, " + w.workers() + " workers "
                + Math.round(three.durationMs()) + " ms");
        return List.of(
                Check.of("every task processed with 1 and with " + w.workers() + " workers",
                        one.totalUnique() == tasks && three.totalUnique() == tasks,
                        one.totalUnique() + " and " + three.totalUnique() + " of " + tasks + " tasks"),
                Check.of("no task handled twice", one.totalDuplicates() == 0 && three.totalDuplicates() == 0,
                        one.totalDuplicates() + " and " + three.totalDuplicates() + " duplicates"),
                Check.of(w.workers() + " workers are faster than 1", three.durationMs() < one.durationMs(),
                        Math.round(three.durationMs()) + " ms against " + Math.round(one.durationMs()) + " ms"));
    }
}
