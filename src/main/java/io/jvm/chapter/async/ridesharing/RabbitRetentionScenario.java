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
 * Message retention on RabbitMQ: acknowledged events are removed from the queues, so a service that subscribes after
 * the events were handled (a new queue bound to the exchange) finds nothing to read.
 */
@Component
public class RabbitRetentionScenario implements Scenario {

    private static final String EXCHANGE = "ride.retention";
    private static final String LATE_QUEUE = "ride.retention.late";

    private final ConnectionFactory connectionFactory;

    public RabbitRetentionScenario(ConnectionFactory connectionFactory) {
        this.connectionFactory = connectionFactory;
    }

    @Override
    public String id() {
        return Criteria.RETENTION;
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
        int events = ctx.messagesOr(w.retentionEvents());
        RunCollector collector = ctx.collector();
        ctx.config().put("events", events);
        ctx.config().put("services", RideService.values().length);

        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        AtomicLong late = new AtomicLong();
        List<SimpleMessageListenerContainer> containers = new ArrayList<>();
        List<String> queues = new ArrayList<>();
        admin.deleteExchange(EXCHANGE);
        TopicExchange exchange = new TopicExchange(EXCHANGE, true, false);
        admin.declareExchange(exchange);
        try {
            for (RideService service : RideService.values()) {
                String queue = "ride.retention." + service.id();
                queues.add(queue);
                RabbitRideSupport.freshQueue(admin, queue);
                RabbitRideSupport.bind(admin, exchange, queue, "ride.#");
                containers.add(RabbitRideSupport.consumer(connectionFactory, RabbitRideSupport.PREFETCH, (message, channel) -> {
                    Envelope envelope = RabbitRideSupport.envelope(message);
                    collector.processed(service.id(), envelope.eventId(), envelope.createdNanos());
                    channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                }, queue));
            }
            RabbitRideSupport.startAndAwait(containers);
            collector.start();
            for (RideEvent event : RideRun.events(events)) {
                template.send(EXCHANGE, RideRun.routingKey(event.type()),
                        RabbitRideSupport.message(event.toEnvelope(id(), w.payloadBytes())));
                collector.published();
            }
            while (!allHandled(collector, events)) {
                Thread.sleep(10);
            }
            ctx.narrator().say("all " + events + " events handled by 3 services, a late service joins");

            queues.add(LATE_QUEUE);
            RabbitRideSupport.freshQueue(admin, LATE_QUEUE);
            RabbitRideSupport.bind(admin, exchange, LATE_QUEUE, "ride.#");
            SimpleMessageListenerContainer lateService = RabbitRideSupport.consumer(connectionFactory,
                    RabbitRideSupport.PREFETCH, (message, channel) -> {
                        late.incrementAndGet();
                        channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                    }, LATE_QUEUE);
            containers.add(lateService);
            RabbitRideSupport.startAndAwait(List.of(lateService));
            long end = System.nanoTime() + RideRun.LATE_WINDOW_MS * 1_000_000;
            while (late.get() < events && System.nanoTime() < end) {
                Thread.sleep(20);
            }
            ctx.narrator().say("the late service can read " + late.get() + " of " + events + " events");
        } finally {
            containers.forEach(RabbitRideSupport::stop);
            queues.forEach(admin::deleteQueue);
            admin.deleteExchange(EXCHANGE);
            template.destroy();
        }

        collector.measure(Criteria.PROCESSED, events);
        collector.measure(Criteria.READABLE_BY_LATE_JOINER, late.get());
        return RideChecks.everyServiceHandledEverything(events, collector);
    }

    static boolean allHandled(RunCollector collector, int events) {
        for (RideService service : RideService.values()) {
            if (collector.uniqueCount(service.id()) < events) {
                return false;
            }
        }
        return true;
    }
}
