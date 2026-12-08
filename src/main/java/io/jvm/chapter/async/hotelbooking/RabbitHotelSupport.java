package io.jvm.chapter.async.hotelbooking;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.BookingTask;
import io.jvm.chapter.async.common.model.Envelope;
import io.jvm.chapter.async.common.workload.HotelWorkload;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Raw Spring AMQP connection code shared by the five hotel criteria on RabbitMQ. Not a broker interface. */
final class RabbitHotelSupport {

    static final int PREFETCH = 10;

    private RabbitHotelSupport() {
    }

    static Message message(Envelope envelope) {
        return MessageBuilder.withBody(envelope.toJson().getBytes(StandardCharsets.UTF_8))
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                .setContentType("application/json")
                .build();
    }

    static Envelope envelope(Message message) {
        return Envelope.fromJson(new String(message.getBody(), StandardCharsets.UTF_8));
    }

    /** Deletes the queue of an earlier run and declares it again, empty and durable. */
    static void freshQueue(RabbitAdmin admin, String queue) {
        admin.deleteQueue(queue);
        admin.declareQueue(QueueBuilder.durable(queue).build());
    }

    /** One worker or handler: its own listener container and channel, manual acknowledgement. */
    static SimpleMessageListenerContainer consumer(ConnectionFactory connectionFactory, int prefetch,
                                                   ChannelAwareMessageListener listener, String... queues) {
        SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(connectionFactory);
        container.setQueueNames(queues);
        container.setConcurrentConsumers(1);
        container.setPrefetchCount(prefetch);
        container.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        container.setShutdownTimeout(100);
        container.setAutoStartup(false);
        container.setMessageListener(listener);
        return container;
    }

    /** Starts the containers and waits until each one has a consumer on its queue. */
    static void startAndAwait(List<SimpleMessageListenerContainer> containers) throws InterruptedException {
        for (SimpleMessageListenerContainer container : containers) {
            container.afterPropertiesSet();
            container.start();
        }
        while (!containers.stream().allMatch(c -> c.isRunning() && c.getActiveConsumerCount() > 0)) {
            Thread.sleep(20);
        }
    }

    static void stop(SimpleMessageListenerContainer container) {
        if (container.isRunning()) {
            container.stop();
        }
        container.destroy();
    }

    /**
     * Publishes {@code tasks} tasks at once to one queue and lets {@code workers} competing workers process them.
     * Used by the throughput and scaling criteria so both measure the same thing.
     */
    static void burst(RunCollector collector, ConnectionFactory connectionFactory, String queue, String scenarioId,
                      int tasks, int workers, HotelWorkload w) throws Exception {
        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        freshQueue(admin, queue);
        List<SimpleMessageListenerContainer> containers = new ArrayList<>();
        try {
            for (int i = 0; i < workers; i++) {
                containers.add(consumer(connectionFactory, PREFETCH, (message, channel) -> {
                    Envelope envelope = envelope(message);
                    Thread.sleep(w.delayMs());
                    collector.processed(HotelRun.SERVICE, envelope.eventId(), envelope.createdNanos());
                    channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                }, queue));
            }
            startAndAwait(containers);
            collector.start();
            for (BookingTask task : BookingTask.allFor(HotelRun.bookings(tasks))) {
                template.send("", queue, message(task.toEnvelope(scenarioId, w.payloadBytes())));
                collector.published();
            }
            while (collector.totalUnique() < tasks) {
                Thread.sleep(10);
            }
        } finally {
            containers.forEach(RabbitHotelSupport::stop);
            admin.deleteQueue(queue);
            template.destroy();
        }
    }
}
