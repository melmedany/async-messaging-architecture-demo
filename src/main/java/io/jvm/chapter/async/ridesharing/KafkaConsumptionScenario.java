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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.CompletableFuture;

/**
 * Consumption model on Kafka: while Analytics is stopped nothing is lost because its group keeps the committed
 * offset; the restarted consumer resumes from that offset and reads the events it missed.
 */
@Component
public class KafkaConsumptionScenario implements Scenario {

    /** Simulated work per event of Analytics, so its backlog takes a measurable time to work off. */
    private static final int ANALYTICS_DELAY_MS = 5;

    private final String bootstrapServers;

    public KafkaConsumptionScenario(@Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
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
        return Broker.KAFKA;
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

        List<KafkaMessageListenerContainer<String, String>> containers = new ArrayList<>();
        List<String> groups = new ArrayList<>();
        boolean stoppedEarly = false;
        double catchUpMs;
        DefaultKafkaProducerFactory<String, String> producerFactory = KafkaRideSupport.producerFactory(bootstrapServers);
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        try (AdminClient admin = KafkaRideSupport.admin(bootstrapServers)) {
            String topic = KafkaRideSupport.createTopic(admin, "ride-consumption", KafkaRideSupport.PARTITIONS);
            try {
                String analyticsGroup = null;
                for (RideService service : RideService.values()) {
                    String group = KafkaRideSupport.newGroup("ride-consumption-" + service.id());
                    groups.add(group);
                    KafkaMessageListenerContainer<String, String> container;
                    if (service == RideService.ANALYTICS) {
                        analyticsGroup = group;
                        container = analyticsConsumer(topic, group, collector, analyticsAcked);
                    } else {
                        container = KafkaRideSupport.consumer(bootstrapServers, topic, group, service.id(), (record, ack) -> {
                            Envelope envelope = Envelope.fromJson(record.value());
                            collector.processed(service.id(), envelope.eventId(), envelope.createdNanos());
                            ack.acknowledge();
                        });
                    }
                    containers.add(container);
                    KafkaRideSupport.startAndAwait(List.of(container));
                }
                ctx.narrator().say("3 services ready, publishing " + events + " events at a steady pace");

                collector.start();
                List<CompletableFuture<?>> sends = new ArrayList<>();
                for (RideEvent event : RideRun.events(events)) {
                    sends.add(KafkaRideSupport.send(template, topic, event.sequence() % KafkaRideSupport.PARTITIONS,
                            event.eventId(), event.toEnvelope(id(), w.payloadBytes())));
                    collector.published();
                    if (event.sequence() + 1 == stopAfter) {
                        template.flush();
                        while (analyticsAcked.get() < stopAfter) {
                            Thread.sleep(5);
                        }
                        KafkaRideSupport.stop(containers.get(RideService.ANALYTICS.ordinal()));
                        stoppedEarly = stopAfter < events;
                        ctx.narrator().say("Analytics stopped after " + stopAfter + " events, the others carry on");
                    }
                    Thread.sleep(w.publishIntervalMs());
                }
                KafkaRideSupport.awaitAll(template, sends);
                for (RideService service : RideService.values()) {
                    while (service != RideService.ANALYTICS && collector.uniqueCount(service.id()) < events) {
                        Thread.sleep(10);
                    }
                }
                ctx.narrator().say("the others handled all " + events + " events, Analytics has "
                        + collector.uniqueCount(analytics) + ", restarting it");

                KafkaMessageListenerContainer<String, String> restarted =
                        analyticsConsumer(topic, analyticsGroup, collector, analyticsAcked);
                containers.add(restarted);
                KafkaRideSupport.startAndAwait(List.of(restarted));
                long restartedAt = System.nanoTime();
                while (collector.uniqueCount(analytics) < events) {
                    Thread.sleep(5);
                }
                catchUpMs = (System.nanoTime() - restartedAt) / 1_000_000.0;
                ctx.narrator().say("Analytics caught up after " + Math.round(catchUpMs) + " ms");
            } finally {
                containers.forEach(KafkaRideSupport::stop);
                KafkaRideSupport.cleanUp(admin, topic, groups);
                producerFactory.destroy();
            }
        }

        collector.measure(Criteria.RECOVERY_MS, catchUpMs);
        collector.measure(Criteria.TOTAL_MS, collector.durationMs());
        List<Check> checks = new ArrayList<>(RideChecks.everyServiceHandledEverything(events, collector));
        checks.add(Check.of("Analytics was stopped before the last event was published", stoppedEarly,
                "stopped after " + stopAfter + " of " + events + " events"));
        return checks;
    }

    private KafkaMessageListenerContainer<String, String> analyticsConsumer(String topic, String group,
                                                                            RunCollector collector, AtomicLong acked) {
        return KafkaRideSupport.consumer(bootstrapServers, topic, group, RideService.ANALYTICS.id(), (record, ack) -> {
            Envelope envelope = Envelope.fromJson(record.value());
            RideRun.pause(ANALYTICS_DELAY_MS);
            collector.processed(RideService.ANALYTICS.id(), envelope.eventId(), envelope.createdNanos());
            ack.acknowledge();
            acked.incrementAndGet();
        });
    }
}
