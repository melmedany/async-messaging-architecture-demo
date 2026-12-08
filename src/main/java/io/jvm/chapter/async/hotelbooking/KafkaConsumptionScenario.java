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

/**
 * Consumption model on Kafka: an uncommitted record is not requeued; after the worker stops, the group rebalances and
 * the new owner of the partition re-reads from the last committed offset.
 */
@Component
public class KafkaConsumptionScenario implements Scenario {

    private static final long WORK_DELAY_MS = 50;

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
        return HotelRun.USE_CASE;
    }

    @Override
    public String broker() {
        return Broker.KAFKA;
    }

    @Override
    public List<Check> run(RunContext ctx) throws Exception {
        HotelWorkload w = HotelWorkload.defaults();
        int bookings = HotelRun.bookings(ctx.messagesOr(w.consumptionTasks()));
        int tasks = bookings * 3;
        RunCollector collector = ctx.collector();
        ConsumptionState state = new ConsumptionState(HotelRun.victimBooking(bookings), collector);
        ctx.config().put("tasks", tasks);
        ctx.config().put("workers", w.workers());
        ctx.config().put("holdMs", HotelRun.HOLD_MS);

        String group = KafkaHotelSupport.newGroup("hotel-consumption");
        List<KafkaMessageListenerContainer<String, String>> workers = new ArrayList<>();
        List<String> names = new ArrayList<>();
        DefaultKafkaProducerFactory<String, String> producerFactory = KafkaHotelSupport.producerFactory(bootstrapServers);
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        try (AdminClient admin = KafkaHotelSupport.admin(bootstrapServers)) {
            String topic = KafkaHotelSupport.createTopic(admin, "hotel-consumption", KafkaHotelSupport.PARTITIONS);
            try {
                for (int i = 1; i <= w.workers(); i++) {
                    String name = "worker-" + i;
                    names.add(name);
                    workers.add(KafkaHotelSupport.consumer(bootstrapServers, topic, group, name, (record, ack) -> {
                        if (state.isFenced(name)) {
                            return; // the held worker commits nothing more
                        }
                        Envelope envelope = Envelope.fromJson(record.value());
                        HotelRun.pause(WORK_DELAY_MS);
                        if (state.handled(name, envelope)) {
                            ack.acknowledge();
                        } else {
                            ctx.narrator().say(name + " holds " + envelope.eventId() + " uncommitted");
                        }
                    }));
                }
                KafkaHotelSupport.startAndAwait(workers);
                collector.start();
                List<CompletableFuture<?>> sends = new ArrayList<>();
                int sequence = 0;
                for (BookingTask task : BookingTask.allFor(bookings)) {
                    sends.add(KafkaHotelSupport.send(template, topic, sequence++ % KafkaHotelSupport.PARTITIONS,
                            task.eventId(), task.toEnvelope(id(), w.payloadBytes())));
                    collector.published();
                }
                KafkaHotelSupport.awaitAll(template, sends);
                ctx.narrator().say("published " + tasks + " tasks to " + w.workers() + " workers");

                while (!(state.recovered() && collector.totalUnique() >= tasks)) {
                    if (state.holdElapsed() && state.claimStop()) {
                        KafkaHotelSupport.stop(workers.get(names.indexOf(state.victim())));
                    state.markStopped();
                        ctx.narrator().say(state.victim() + " stopped, the group rebalances and re-reads its uncommitted records");
                    }
                    Thread.sleep(10);
                }
                ctx.narrator().say("held task redone after " + Math.round(state.recoveryMs()) + " ms");
            } finally {
                workers.forEach(KafkaHotelSupport::stop);
                KafkaHotelSupport.cleanUp(admin, topic, List.of(group));
                producerFactory.destroy();
            }
        }
        return state.finish(tasks, bookings);
    }
}
