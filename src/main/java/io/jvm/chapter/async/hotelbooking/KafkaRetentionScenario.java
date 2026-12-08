package io.jvm.chapter.async.hotelbooking;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.BookingTask;
import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.Envelope;
import io.jvm.chapter.async.common.model.RunContext;
import io.jvm.chapter.async.common.model.Scenario;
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
 * Message retention on Kafka: handled tasks stay in the log, so a consumer in a new group that starts after the tasks
 * were handled reads them all from the earliest offset.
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
        return HotelRun.USE_CASE;
    }

    @Override
    public String broker() {
        return Broker.KAFKA;
    }

    @Override
    public List<Check> run(RunContext ctx) throws Exception {
        HotelWorkload w = HotelWorkload.defaults();
        int bookings = HotelRun.bookings(ctx.messagesOr(w.retentionTasks()));
        int tasks = bookings * 3;
        RunCollector collector = ctx.collector();
        ctx.config().put("tasks", tasks);
        ctx.config().put("workers", w.workers());

        AtomicLong acked = new AtomicLong();
        AtomicLong late = new AtomicLong();
        String group = KafkaHotelSupport.newGroup("hotel-retention");
        String lateGroup = KafkaHotelSupport.newGroup("hotel-retention-late");
        List<KafkaMessageListenerContainer<String, String>> containers = new ArrayList<>();
        DefaultKafkaProducerFactory<String, String> producerFactory = KafkaHotelSupport.producerFactory(bootstrapServers);
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        try (AdminClient admin = KafkaHotelSupport.admin(bootstrapServers)) {
            String topic = KafkaHotelSupport.createTopic(admin, "hotel-retention", KafkaHotelSupport.PARTITIONS);
            try {
                for (int i = 0; i < w.workers(); i++) {
                    containers.add(KafkaHotelSupport.consumer(bootstrapServers, topic, group, "worker-" + (i + 1), (record, ack) -> {
                        Envelope envelope = Envelope.fromJson(record.value());
                        HotelRun.pause(w.delayMs());
                        collector.processed(HotelRun.SERVICE, envelope.eventId(), envelope.createdNanos());
                        ack.acknowledge();
                        acked.incrementAndGet();
                    }));
                }
                KafkaHotelSupport.startAndAwait(containers);
                collector.start();
                List<CompletableFuture<?>> sends = new ArrayList<>();
                int sequence = 0;
                for (BookingTask task : BookingTask.allFor(bookings)) {
                    sends.add(KafkaHotelSupport.send(template, topic, sequence++ % KafkaHotelSupport.PARTITIONS,
                            task.eventId(), task.toEnvelope(id(), w.payloadBytes())));
                    collector.published();
                }
                KafkaHotelSupport.awaitAll(template, sends);
                while (acked.get() < tasks) {
                    Thread.sleep(10);
                }
                ctx.narrator().say("all " + tasks + " tasks done and committed, a late consumer joins");

                KafkaMessageListenerContainer<String, String> lateConsumer = KafkaHotelSupport.consumer(bootstrapServers,
                        topic, lateGroup, "late-joiner", (record, ack) -> {
                            late.incrementAndGet();
                            ack.acknowledge();
                        });
                containers.add(lateConsumer);
                KafkaHotelSupport.startAndAwait(List.of(lateConsumer));
                long end = System.nanoTime() + HotelRun.LATE_WINDOW_MS * 1_000_000;
                while (late.get() < tasks && System.nanoTime() < end) {
                    Thread.sleep(20);
                }
                ctx.narrator().say("the late consumer can read " + late.get() + " of " + tasks + " tasks");
            } finally {
                containers.forEach(KafkaHotelSupport::stop);
                KafkaHotelSupport.cleanUp(admin, topic, List.of(group, lateGroup));
                producerFactory.destroy();
            }
        }

        collector.measure(Criteria.PROCESSED, collector.totalUnique());
        collector.measure(Criteria.READABLE_BY_LATE_JOINER, late.get());
        return List.of(
                Check.of("every task was processed once", collector.uniqueIds(HotelRun.SERVICE).equals(HotelRun.expectedIds(bookings))
                        && collector.totalDuplicates() == 0, collector.totalUnique() + " of " + tasks + " tasks"),
                Check.equal("tasks acknowledged before the late joiner", (long) tasks, acked.get()));
    }
}
