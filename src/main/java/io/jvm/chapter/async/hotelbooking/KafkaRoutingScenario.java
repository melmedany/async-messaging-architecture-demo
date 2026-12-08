package io.jvm.chapter.async.hotelbooking;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.BookingTask;
import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.Envelope;
import io.jvm.chapter.async.common.model.RunContext;
import io.jvm.chapter.async.common.model.Scenario;
import io.jvm.chapter.async.common.model.TaskType;
import io.jvm.chapter.async.common.workload.HotelWorkload;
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
 * Routing flexibility on Kafka: there is one topic and no routing, so each handler has its own consumer group, reads
 * every task and discards the types it does not need.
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
        return HotelRun.USE_CASE;
    }

    @Override
    public String broker() {
        return Broker.KAFKA;
    }

    @Override
    public List<Check> run(RunContext ctx) throws Exception {
        HotelWorkload w = HotelWorkload.defaults();
        int bookings = HotelRun.bookings(ctx.messagesOr(w.routingTasks()));
        int tasks = bookings * TaskType.values().length;
        RunCollector collector = ctx.collector();
        ctx.config().put("tasks", tasks);
        ctx.config().put("handlers", TaskType.values().length);

        AtomicLong received = new AtomicLong();
        List<KafkaMessageListenerContainer<String, String>> handlers = new ArrayList<>();
        List<String> groups = new ArrayList<>();
        DefaultKafkaProducerFactory<String, String> producerFactory = KafkaHotelSupport.producerFactory(bootstrapServers);
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        try (AdminClient admin = KafkaHotelSupport.admin(bootstrapServers)) {
            String topic = KafkaHotelSupport.createTopic(admin, "hotel-routing", KafkaHotelSupport.PARTITIONS);
            try {
                for (TaskType type : TaskType.values()) {
                    String group = KafkaHotelSupport.newGroup("hotel-routing-" + type.name().toLowerCase());
                    groups.add(group);
                    handlers.add(KafkaHotelSupport.consumer(bootstrapServers, topic, group, "handler-" + type, (record, ack) -> {
                        received.incrementAndGet();
                        Envelope envelope = Envelope.fromJson(record.value());
                        if (BookingTask.from(envelope).type() == type) {
                            collector.processed(type.name(), envelope.eventId(), envelope.createdNanos());
                        }
                        ack.acknowledge();
                    }));
                }
                handlers.forEach(KafkaMessageListenerContainer::start);
                while (!handlers.stream().allMatch(h -> h.isRunning() && !h.getAssignedPartitions().isEmpty())) {
                    Thread.sleep(20);
                }
                ctx.narrator().say("3 handlers ready, publishing " + tasks + " tasks");

                collector.start();
                List<CompletableFuture<?>> sends = new ArrayList<>();
                int sequence = 0;
                for (BookingTask task : BookingTask.allFor(bookings)) {
                    sends.add(KafkaHotelSupport.send(template, topic, sequence++ % KafkaHotelSupport.PARTITIONS,
                            task.eventId(), task.toEnvelope(id(), w.payloadBytes())));
                    collector.published();
                }
                KafkaHotelSupport.awaitAll(template, sends);
                long expectedReceived = (long) tasks * TaskType.values().length;
                while (received.get() < expectedReceived) {
                    Thread.sleep(10);
                }
                ctx.narrator().say("handlers received " + received.get() + " messages for " + tasks + " tasks");
            } finally {
                handlers.forEach(KafkaHotelSupport::stop);
                KafkaHotelSupport.cleanUp(admin, topic, groups);
                producerFactory.destroy();
            }
        }

        long needed = collector.totalUnique();
        collector.measure(Criteria.NEEDED, needed);
        collector.measure(Criteria.RECEIVED, received.get());
        collector.measure(Criteria.DISCARDED, received.get() - needed);
        return RoutingChecks.of(bookings, collector, received.get(), (long) tasks * TaskType.values().length);
    }
}
