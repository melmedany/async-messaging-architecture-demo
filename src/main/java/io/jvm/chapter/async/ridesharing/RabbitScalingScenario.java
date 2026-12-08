package io.jvm.chapter.async.ridesharing;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.RideService;
import io.jvm.chapter.async.common.model.RunContext;
import io.jvm.chapter.async.common.model.Scenario;
import io.jvm.chapter.async.common.workload.RideWorkload;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Scaling on RabbitMQ: the same events are handled by one Analytics instance and then by three competing
 * consumers on the same queue. Adding an instance needs no other change.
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
        return RideRun.USE_CASE;
    }

    @Override
    public String broker() {
        return Broker.RABBITMQ;
    }

    @Override
    public List<Check> run(RunContext ctx) throws Exception {
        RideWorkload w = RideWorkload.defaults();
        int events = ctx.messagesOr(w.scalingEvents());
        RunCollector collector = ctx.collector();
        ctx.config().put("events", events);
        ctx.config().put("instances", w.services());
        ctx.config().put("delayMs", w.scalingDelayMs());

        RunCollector one = new RunCollector();
        ctx.narrator().say(events + " events to Analytics with 1 instance");
        RabbitRideSupport.analytics(one, connectionFactory, "ride.scaling.one", id(), events, 1, w.scalingDelayMs(), w.payloadBytes());
        ctx.narrator().say(events + " events to Analytics with " + w.services() + " instances");
        RabbitRideSupport.analytics(collector, connectionFactory, "ride.scaling.three", id(), events, w.services(), w.scalingDelayMs(), w.payloadBytes());

        collector.measure(Criteria.ONE_MS, one.durationMs());
        collector.measure(Criteria.THREE_MS, collector.durationMs());
        ctx.narrator().say("1 instance " + Math.round(one.durationMs()) + " ms, " + w.services() + " instances "
                + Math.round(collector.durationMs()) + " ms");
        String analytics = RideService.ANALYTICS.id();
        return List.of(
                Check.of("every event handled with 1 and with " + w.services() + " instances",
                        one.uniqueCount(analytics) == events && collector.uniqueCount(analytics) == events,
                        one.uniqueCount(analytics) + " and " + collector.uniqueCount(analytics) + " of " + events + " events"),
                Check.of("no event handled twice", one.totalDuplicates() == 0 && collector.totalDuplicates() == 0,
                        one.totalDuplicates() + " and " + collector.totalDuplicates() + " duplicates"),
                Check.of(w.services() + " instances are faster than 1", collector.durationMs() < one.durationMs(),
                        Math.round(collector.durationMs()) + " ms against " + Math.round(one.durationMs()) + " ms"));
    }
}
