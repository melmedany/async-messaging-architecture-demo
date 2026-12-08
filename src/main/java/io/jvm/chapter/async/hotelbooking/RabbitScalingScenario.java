package io.jvm.chapter.async.hotelbooking;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.RunContext;
import io.jvm.chapter.async.common.model.Scenario;
import io.jvm.chapter.async.common.workload.HotelWorkload;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Scaling on RabbitMQ: the same burst is processed by one worker and then by three competing consumers on the
 * same queue. Adding a consumer needs no other change.
 */
@Component
public class RabbitScalingScenario implements Scenario {

    private final ConnectionFactory connectionFactory;

    public RabbitScalingScenario(ConnectionFactory connectionFactory) {
        this.connectionFactory = connectionFactory;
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
        return Broker.RABBITMQ;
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
        RabbitHotelSupport.burst(one, connectionFactory, "hotel.scaling.one", id(), tasks, 1, w);
        RunCollector three = collector;
        ctx.narrator().say(tasks + " tasks with " + w.workers() + " workers");
        RabbitHotelSupport.burst(three, connectionFactory, "hotel.scaling.three", id(), tasks, w.workers(), w);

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
