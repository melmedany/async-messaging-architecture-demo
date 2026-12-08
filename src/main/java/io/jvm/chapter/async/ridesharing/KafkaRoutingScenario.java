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
import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Routing flexibility on Kafka: one topic and no routing. Each service has its own consumer group, reads every event
 * and discards the types it does not need.
 */
@Component
public class KafkaRoutingScenario implements Scenario {

    private final String bootstrapServers;

    public KafkaRoutingScenario(@Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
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
        return Broker.KAFKA;
    }

    @Override
    public List<Check> run(RunContext ctx) throws Exception {
        RideWorkload w = RideWorkload.defaults();
        int events = ctx.messagesOr(w.routingEvents());
        RunCollector collector = ctx.collector();
        ctx.config().put("events", events);
        ctx.config().put("services", RideService.values().length);

        AtomicLong received = new AtomicLong();
        List<KafkaMessageListenerContainer<String, String>> services = new ArrayList<>();
        List<String> groups = new ArrayList<>();
        DefaultKafkaProducerFactory<String, String> producerFactory = KafkaRideSupport.producerFactory(bootstrapServers);
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        try (AdminClient admin = KafkaRideSupport.admin(bootstrapServers)) {
            String topic = KafkaRideSupport.createTopic(admin, "ride-routing", KafkaRideSupport.PARTITIONS);
            try {
                for (RideService service : RideService.values()) {
                    String group = KafkaRideSupport.newGroup("ride-routing-" + service.id());
                    groups.add(group);
                    services.add(KafkaRideSupport.consumer(bootstrapServers, topic, group, service.id(), (record, ack) -> {
                        received.incrementAndGet();
                        Envelope envelope = Envelope.fromJson(record.value());
                        if (RideRun.needs(service).contains(EventType.valueOf(envelope.eventType()))) {
                            collector.processed(service.id(), envelope.eventId(), envelope.createdNanos());
                        }
                        ack.acknowledge();
                    }));
                }
                for (KafkaMessageListenerContainer<String, String> service : services) {
                    KafkaRideSupport.startAndAwait(List.of(service));
                }
                ctx.narrator().say("3 services ready, publishing " + events + " events");

                collector.start();
                List<CompletableFuture<?>> sends = new ArrayList<>();
                for (RideEvent event : RideRun.events(events)) {
                    sends.add(KafkaRideSupport.send(template, topic, event.sequence() % KafkaRideSupport.PARTITIONS,
                            event.eventId(), event.toEnvelope(id(), w.payloadBytes())));
                    collector.published();
                }
                KafkaRideSupport.awaitAll(template, sends);
                long expectedReceived = (long) events * RideService.values().length;
                while (received.get() < expectedReceived) {
                    Thread.sleep(10);
                }
                ctx.narrator().say("services received " + received.get() + " messages for " + events + " events");
            } finally {
                services.forEach(KafkaRideSupport::stop);
                KafkaRideSupport.cleanUp(admin, topic, groups);
                producerFactory.destroy();
            }
        }

        long needed = collector.totalUnique();
        collector.measure(Criteria.NEEDED, needed);
        collector.measure(Criteria.RECEIVED, received.get());
        collector.measure(Criteria.DISCARDED, received.get() - needed);
        return RideChecks.routing(events, collector, received.get(), (long) events * RideService.values().length);
    }
}
