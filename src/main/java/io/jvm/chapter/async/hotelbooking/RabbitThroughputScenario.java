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
 * Throughput behavior on RabbitMQ: a burst of tasks is published at once to one queue and three competing
 * workers with a prefetch window process it.
 */
@Component
public class RabbitThroughputScenario implements Scenario {

    private final ConnectionFactory connectionFactory;

    public RabbitThroughputScenario(ConnectionFactory connectionFactory) {
        this.connectionFactory = connectionFactory;
    }

    @Override
    public String id() {
        return Criteria.THROUGHPUT;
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
        ctx.narrator().say("burst of " + tasks + " tasks, " + w.workers() + " workers, " + w.delayMs() + " ms of work each");
        RabbitHotelSupport.burst(collector, connectionFactory, "hotel.throughput", id(), tasks, w.workers(), w);
        collector.measure(Criteria.DURATION_MS, collector.durationMs());
        collector.measure(Criteria.AVG_LATENCY_MS, collector.avgLatencyMs());
        collector.measure(Criteria.P95_LATENCY_MS, collector.p95LatencyMs());
        ctx.narrator().say("done in " + Math.round(collector.durationMs()) + " ms");
        return List.of(
                Check.equal("every task processed", (long) tasks, collector.totalUnique()),
                Check.equal("no task handled twice", 0L, collector.totalDuplicates()));
    }
}
