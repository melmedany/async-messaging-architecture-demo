package io.jvm.chapter.async.ridesharing;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.Envelope;
import io.jvm.chapter.async.common.model.RideEvent;
import io.jvm.chapter.async.common.model.RideService;
import io.jvm.chapter.async.common.model.RunContext;
import io.jvm.chapter.async.common.model.Scenario;
import io.jvm.chapter.async.common.workload.RideWorkload;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Consumption model on RabbitMQ: while Analytics is stopped its queue keeps the events, and the restarted
 * consumer simply drains the queue. The broker tracks what Analytics still has to read.
 */
@Component
public class RabbitConsumptionScenario implements Scenario {

    /** Simulated work per event of Analytics, so its backlog takes a measurable time to work off. */
    private static final int ANALYTICS_DELAY_MS = 5;

    private static final String EXCHANGE = "ride.consumption";

    private final ConnectionFactory connectionFactory;

    public RabbitConsumptionScenario(ConnectionFactory connectionFactory) {
        this.connectionFactory = connectionFactory;
    }

    @Override
    public String id() {
        return Criteria.CONSUMPTION;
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
        int events = ctx.messagesOr(w.consumptionEvents());
        int stopAfter = w.stopAfterEvents(events);
        RunCollector collector = ctx.collector();
        String analytics = RideService.ANALYTICS.id();
        AtomicLong analyticsAcked = new AtomicLong();
        ctx.config().put("events", events);
        ctx.config().put("services", RideService.values().length);
        ctx.config().put("stopAtPercent", w.stopAtPercent());
        ctx.config().put("publishIntervalMs", w.publishIntervalMs());

        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        List<SimpleMessageListenerContainer> containers = new ArrayList<>();
        List<String> queues = new ArrayList<>();
        SimpleMessageListenerContainer[] analyticsContainer = new SimpleMessageListenerContainer[1];
        String analyticsQueue = EXCHANGE + "." + analytics;
        boolean stoppedEarly = false;
        double catchUpMs;
        admin.deleteExchange(EXCHANGE);
        TopicExchange exchange = new TopicExchange(EXCHANGE, true, false);
        admin.declareExchange(exchange);
        try {
            for (RideService service : RideService.values()) {
                String queue = EXCHANGE + "." + service.id();
                queues.add(queue);
                RabbitRideSupport.freshQueue(admin, queue);
                RabbitRideSupport.bind(admin, exchange, queue, "ride.#");
                if (service == RideService.ANALYTICS) {
                    analyticsContainer[0] = analyticsConsumer(analyticsQueue, collector, analyticsAcked);
                    containers.add(analyticsContainer[0]);
                } else {
                    containers.add(RabbitRideSupport.consumer(connectionFactory, RabbitRideSupport.PREFETCH, (message, channel) -> {
                        Envelope envelope = RabbitRideSupport.envelope(message);
                        collector.processed(service.id(), envelope.eventId(), envelope.createdNanos());
                        channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                    }, queue));
                }
            }
            RabbitRideSupport.startAndAwait(containers);
            ctx.narrator().say("3 services ready, publishing " + events + " events at a steady pace");

            collector.start();
            for (RideEvent event : RideRun.events(events)) {
                template.send(EXCHANGE, RideRun.routingKey(event.type()),
                        RabbitRideSupport.message(event.toEnvelope(id(), w.payloadBytes())));
                collector.published();
                if (event.sequence() + 1 == stopAfter) {
                    while (analyticsAcked.get() < stopAfter) {
                        Thread.sleep(5);
                    }
                    RabbitRideSupport.stop(analyticsContainer[0]);
                    stoppedEarly = stopAfter < events;
                    ctx.narrator().say("Analytics stopped after " + stopAfter + " events, the others carry on");
                }
                Thread.sleep(w.publishIntervalMs());
            }
            for (RideService service : RideService.values()) {
                while (service != RideService.ANALYTICS && collector.uniqueCount(service.id()) < events) {
                    Thread.sleep(10);
                }
            }
            ctx.narrator().say("the others handled all " + events + " events, Analytics has "
                    + collector.uniqueCount(analytics) + ", restarting it");

            SimpleMessageListenerContainer restarted = analyticsConsumer(analyticsQueue, collector, analyticsAcked);
            containers.add(restarted);
            RabbitRideSupport.startAndAwait(List.of(restarted));
            long restartedAt = System.nanoTime();
            while (collector.uniqueCount(analytics) < events) {
                Thread.sleep(5);
            }
            catchUpMs = (System.nanoTime() - restartedAt) / 1_000_000.0;
            ctx.narrator().say("Analytics caught up after " + Math.round(catchUpMs) + " ms");
        } finally {
            containers.forEach(RabbitRideSupport::stop);
            queues.forEach(admin::deleteQueue);
            admin.deleteExchange(EXCHANGE);
            template.destroy();
        }

        collector.measure(Criteria.RECOVERY_MS, catchUpMs);
        collector.measure(Criteria.TOTAL_MS, collector.durationMs());
        List<Check> checks = new ArrayList<>(RideChecks.everyServiceHandledEverything(events, collector));
        checks.add(Check.of("Analytics was stopped before the last event was published", stoppedEarly,
                "stopped after " + stopAfter + " of " + events + " events"));
        return checks;
    }

    private SimpleMessageListenerContainer analyticsConsumer(String queue, RunCollector collector, AtomicLong acked) {
        return RabbitRideSupport.consumer(connectionFactory, RabbitRideSupport.PREFETCH, (message, channel) -> {
            Envelope envelope = RabbitRideSupport.envelope(message);
            Thread.sleep(ANALYTICS_DELAY_MS);
            collector.processed(RideService.ANALYTICS.id(), envelope.eventId(), envelope.createdNanos());
            channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
            acked.incrementAndGet();
        }, queue);
    }
}
