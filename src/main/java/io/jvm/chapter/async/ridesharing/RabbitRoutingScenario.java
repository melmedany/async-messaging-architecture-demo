package io.jvm.chapter.async.ridesharing;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.Envelope;
import io.jvm.chapter.async.common.model.EventType;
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
 * Routing flexibility on RabbitMQ: a topic exchange with one queue per service, bound once per event type the service
 * needs. The broker delivers each service only its own types, so nothing has to be discarded.
 */
@Component
public class RabbitRoutingScenario implements Scenario {

    private static final String EXCHANGE = "ride.routing";

    private final ConnectionFactory connectionFactory;

    public RabbitRoutingScenario(ConnectionFactory connectionFactory) {
        this.connectionFactory = connectionFactory;
    }

    @Override
    public String id() {
        return Criteria.ROUTING;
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
        int events = ctx.messagesOr(w.routingEvents());
        RunCollector collector = ctx.collector();
        ctx.config().put("events", events);
        ctx.config().put("services", RideService.values().length);

        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        AtomicLong received = new AtomicLong();
        List<SimpleMessageListenerContainer> services = new ArrayList<>();
        List<String> queues = new ArrayList<>();
        long expectedReceived = 0;
        admin.deleteExchange(EXCHANGE);
        TopicExchange exchange = new TopicExchange(EXCHANGE, true, false);
        admin.declareExchange(exchange);
        try {
            for (RideService service : RideService.values()) {
                String queue = "ride.routing." + service.id();
                queues.add(queue);
                RabbitRideSupport.freshQueue(admin, queue);
                for (EventType type : RideRun.needs(service)) {
                    RabbitRideSupport.bind(admin, exchange, queue, RideRun.routingKey(type));
                }
                expectedReceived += RideRun.expectedIds(events, service).size();
                services.add(RabbitRideSupport.consumer(connectionFactory, RabbitRideSupport.PREFETCH, (message, channel) -> {
                    received.incrementAndGet();
                    Envelope envelope = RabbitRideSupport.envelope(message);
                    collector.processed(service.id(), envelope.eventId(), envelope.createdNanos());
                    channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                }, queue));
            }
            RabbitRideSupport.startAndAwait(services);
            ctx.narrator().say("3 services ready, publishing " + events + " events");

            collector.start();
            for (RideEvent event : RideRun.events(events)) {
                template.send(EXCHANGE, RideRun.routingKey(event.type()),
                        RabbitRideSupport.message(event.toEnvelope(id(), w.payloadBytes())));
                collector.published();
            }
            while (received.get() < expectedReceived) {
                Thread.sleep(10);
            }
            ctx.narrator().say("services received " + received.get() + " messages for " + events + " events");
        } finally {
            services.forEach(RabbitRideSupport::stop);
            queues.forEach(admin::deleteQueue);
            admin.deleteExchange(EXCHANGE);
            template.destroy();
        }

        long needed = collector.totalUnique();
        collector.measure(Criteria.NEEDED, needed);
        collector.measure(Criteria.RECEIVED, received.get());
        collector.measure(Criteria.DISCARDED, received.get() - needed);
        return RideChecks.routing(events, collector, received.get(), expectedReceived);
    }
}
