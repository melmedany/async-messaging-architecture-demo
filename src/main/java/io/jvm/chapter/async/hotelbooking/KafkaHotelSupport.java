package io.jvm.chapter.async.hotelbooking;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.BookingTask;
import io.jvm.chapter.async.common.model.Envelope;
import io.jvm.chapter.async.common.workload.HotelWorkload;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Raw Spring Kafka connection code shared by the five hotel criteria on Kafka. Not a broker interface. */
final class KafkaHotelSupport {

    static final int PARTITIONS = 3;

    private KafkaHotelSupport() {
    }

    static AdminClient admin(String bootstrapServers) {
        Map<String, Object> config = new HashMap<>();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15_000);
        return AdminClient.create(config);
    }

    static DefaultKafkaProducerFactory<String, String> producerFactory(String bootstrapServers) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        return new DefaultKafkaProducerFactory<>(config);
    }

    /** Creates a run-owned topic with a random suffix, so no earlier run can interfere. */
    static String createTopic(AdminClient admin, String name, int partitions) throws Exception {
        String topic = name + "-" + UUID.randomUUID().toString().substring(0, 8);
        admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get(15, TimeUnit.SECONDS);
        return topic;
    }

    static String newGroup(String name) {
        return name + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    static void cleanUp(AdminClient admin, String topic, List<String> groups) {
        try {
            admin.deleteConsumerGroups(groups).all().get(10, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // run-owned groups are unused afterwards
        }
        try {
            admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // the topic name is unique to this run
        }
    }

    /** One worker or handler: a listener container in a consumer group, manual commit of every acknowledged record. */
    static KafkaMessageListenerContainer<String, String> consumer(String bootstrapServers, String topic, String group,
                                                                  String clientId,
                                                                  AcknowledgingMessageListener<String, String> listener) {
        Map<String, Object> consumer = new HashMap<>();
        consumer.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumer.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumer.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumer.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumer.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumer.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10);
        consumer.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 6_000);
        consumer.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 2_000);

        ContainerProperties properties = new ContainerProperties(topic);
        properties.setGroupId(group);
        properties.setClientId(clientId);
        properties.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        properties.setMessageListener(listener);
        return new KafkaMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(consumer), properties);
    }

    /** True once every container owns at least one partition and all partitions are owned. */
    static boolean assigned(List<KafkaMessageListenerContainer<String, String>> containers) {
        int total = 0;
        for (KafkaMessageListenerContainer<String, String> container : containers) {
            if (!container.isRunning() || container.getAssignedPartitions().isEmpty()) {
                return false;
            }
            total += container.getAssignedPartitions().size();
        }
        return total == PARTITIONS;
    }

    static void startAndAwait(List<KafkaMessageListenerContainer<String, String>> containers)
            throws InterruptedException {
        containers.forEach(KafkaMessageListenerContainer::start);
        while (!assigned(containers)) {
            Thread.sleep(20);
        }
    }

    static void stop(KafkaMessageListenerContainer<String, String> container) {
        if (container.isRunning()) {
            container.stop();
        }
    }

    /** Sends the task to the given partition, keyed by its event id. */
    static CompletableFuture<?> send(KafkaTemplate<String, String> template, String topic, int partition,
                                     String key, Envelope envelope) {
        return template.send(topic, partition, key, envelope.toJson());
    }

    static void awaitAll(KafkaTemplate<String, String> template, List<CompletableFuture<?>> sends) throws Exception {
        template.flush();
        for (CompletableFuture<?> send : sends) {
            send.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * Publishes {@code tasks} tasks at once, spread evenly over the three partitions, and lets {@code workers}
     * consumers of one group process them. Used by the throughput and scaling criteria so both measure the same thing.
     */
    static void burst(RunCollector collector, String bootstrapServers, String name, String scenarioId, int tasks,
                      int workers, HotelWorkload w) throws Exception {
        String group = newGroup(name);
        List<KafkaMessageListenerContainer<String, String>> containers = new ArrayList<>();
        DefaultKafkaProducerFactory<String, String> producerFactory = producerFactory(bootstrapServers);
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        try (AdminClient admin = admin(bootstrapServers)) {
            String topic = createTopic(admin, name, PARTITIONS);
            try {
                for (int i = 0; i < workers; i++) {
                    containers.add(consumer(bootstrapServers, topic, group, "worker-" + (i + 1), (record, ack) -> {
                        Envelope envelope = Envelope.fromJson(record.value());
                        HotelRun.pause(w.delayMs());
                        collector.processed(HotelRun.SERVICE, envelope.eventId(), envelope.createdNanos());
                        ack.acknowledge();
                    }));
                }
                startAndAwait(containers);
                collector.start();
                List<CompletableFuture<?>> sends = new ArrayList<>();
                int sequence = 0;
                for (BookingTask task : BookingTask.allFor(HotelRun.bookings(tasks))) {
                    sends.add(send(template, topic, sequence++ % PARTITIONS, task.eventId(),
                            task.toEnvelope(scenarioId, w.payloadBytes())));
                    collector.published();
                }
                awaitAll(template, sends);
                while (collector.totalUnique() < tasks) {
                    Thread.sleep(10);
                }
            } finally {
                containers.forEach(KafkaHotelSupport::stop);
                cleanUp(admin, topic, List.of(group));
                producerFactory.destroy();
            }
        }
    }
}
