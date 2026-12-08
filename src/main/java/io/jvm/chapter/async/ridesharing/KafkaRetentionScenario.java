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
 * Message retention on Kafka: handled events stay in the log, so a service in a new consumer group that joins after the
 * events were handled reads them all from the earliest offset.
 */
@Component
public class KafkaRetentionScenario implements Scenario {

    private final String bootstrapServers;

    public KafkaRetentionScenario(@Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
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
        return Broker.KAFKA;
    }

    @Override
    public List<Check> run(RunContext ctx) throws Exception {
        RideWorkload w = RideWorkload.defaults();
        int events = ctx.messagesOr(w.retentionEvents());
        RunCollector collector = ctx.collector();
        ctx.config().put("events", events);
        ctx.config().put("services", RideService.values().length);

        AtomicLong late = new AtomicLong();
        List<KafkaMessageListenerContainer<String, String>> containers = new ArrayList<>();
        List<String> groups = new ArrayList<>();
        DefaultKafkaProducerFactory<String, String> producerFactory = KafkaRideSupport.producerFactory(bootstrapServers);
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        try (AdminClient admin = KafkaRideSupport.admin(bootstrapServers)) {
            String topic = KafkaRideSupport.createTopic(admin, "ride-retention", KafkaRideSupport.PARTITIONS);
            try {
                for (RideService service : RideService.values()) {
                    String group = KafkaRideSupport.newGroup("ride-retention-" + service.id());
                    groups.add(group);
                    KafkaMessageListenerContainer<String, String> container = KafkaRideSupport.consumer(bootstrapServers,
                            topic, group, service.id(), (record, ack) -> {
                                Envelope envelope = Envelope.fromJson(record.value());
                                collector.processed(service.id(), envelope.eventId(), envelope.createdNanos());
                                ack.acknowledge();
                            });
                    containers.add(container);
                    KafkaRideSupport.startAndAwait(List.of(container));
                }
                collector.start();
                List<CompletableFuture<?>> sends = new ArrayList<>();
                for (RideEvent event : RideRun.events(events)) {
                    sends.add(KafkaRideSupport.send(template, topic, event.sequence() % KafkaRideSupport.PARTITIONS,
                            event.eventId(), event.toEnvelope(id(), w.payloadBytes())));
                    collector.published();
                }
                KafkaRideSupport.awaitAll(template, sends);
                while (!RabbitRetentionScenario.allHandled(collector, events)) {
                    Thread.sleep(10);
                }
                ctx.narrator().say("all " + events + " events handled by 3 services, a late service joins");

                String lateGroup = KafkaRideSupport.newGroup("ride-retention-late");
                groups.add(lateGroup);
                KafkaMessageListenerContainer<String, String> lateService = KafkaRideSupport.consumer(bootstrapServers,
                        topic, lateGroup, "late-joiner", (record, ack) -> {
                            late.incrementAndGet();
                            ack.acknowledge();
                        });
                containers.add(lateService);
                KafkaRideSupport.startAndAwait(List.of(lateService));
                long end = System.nanoTime() + RideRun.LATE_WINDOW_MS * 1_000_000;
                while (late.get() < events && System.nanoTime() < end) {
                    Thread.sleep(20);
                }
                ctx.narrator().say("the late service can read " + late.get() + " of " + events + " events");
            } finally {
                containers.forEach(KafkaRideSupport::stop);
                KafkaRideSupport.cleanUp(admin, topic, groups);
                producerFactory.destroy();
            }
        }

        collector.measure(Criteria.PROCESSED, events);
        collector.measure(Criteria.READABLE_BY_LATE_JOINER, late.get());
        return RideChecks.everyServiceHandledEverything(events, collector);
    }
}
