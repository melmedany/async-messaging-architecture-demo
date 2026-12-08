package io.jvm.chapter.async.ridesharing;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Envelope;
import io.jvm.chapter.async.common.model.RideEvent;
import io.jvm.chapter.async.common.model.RideService;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Raw Spring AMQP connection code shared by the five ride criteria on RabbitMQ. Not a broker interface. */
final class RabbitRideSupport {

    static final int PREFETCH = 10;

    private RabbitRideSupport() {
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

    /** Declares a fresh queue and binds it to the exchange with the given routing key. */
    static void bind(RabbitAdmin admin, TopicExchange exchange, String queue, String routingKey) {
        Queue declared = QueueBuilder.durable(queue).build();
        Binding binding = BindingBuilder.bind(declared).to(exchange).with(routingKey);
        admin.declareBinding(binding);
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
     * Publishes {@code events} events at once to a topic exchange with one queue per service; the three services
     * handle every event with no simulated work. Used by the throughput criterion.
     */
    static void fanOut(RunCollector collector, ConnectionFactory connectionFactory, String exchangeName,
                       String scenarioId, int events, int payloadBytes) throws Exception {
        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        List<SimpleMessageListenerContainer> containers = new ArrayList<>();
        List<String> queues = new ArrayList<>();
        admin.deleteExchange(exchangeName);
        TopicExchange exchange = new TopicExchange(exchangeName, true, false);
        admin.declareExchange(exchange);
        try {
            for (RideService service : RideService.values()) {
                String queue = exchangeName + "." + service.id();
                queues.add(queue);
                freshQueue(admin, queue);
                bind(admin, exchange, queue, "ride.#");
                containers.add(consumer(connectionFactory, PREFETCH, (message, channel) -> {
                    Envelope envelope = envelope(message);
                    collector.processed(service.id(), envelope.eventId(), envelope.createdNanos());
                    channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                }, queue));
            }
            startAndAwait(containers);
            collector.start();
            for (RideEvent event : RideRun.events(events)) {
                template.send(exchangeName, RideRun.routingKey(event.type()),
                        message(event.toEnvelope(scenarioId, payloadBytes)));
                collector.published();
            }
            while (!RabbitRetentionScenario.allHandled(collector, events)) {
                Thread.sleep(10);
            }
        } finally {
            containers.forEach(RabbitRideSupport::stop);
            queues.forEach(admin::deleteQueue);
            admin.deleteExchange(exchangeName);
            template.destroy();
        }
    }

    /**
     * Publishes {@code events} events at once to one queue that {@code instances} competing Analytics consumers share,
     * each doing {@code delayMs} of work per event. Used by the scaling criterion.
     */
    static void analytics(RunCollector collector, ConnectionFactory connectionFactory, String queue, String scenarioId,
                          int events, int instances, int delayMs, int payloadBytes) throws Exception {
        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        freshQueue(admin, queue);
        List<SimpleMessageListenerContainer> containers = new ArrayList<>();
        try {
            for (int i = 0; i < instances; i++) {
                containers.add(consumer(connectionFactory, PREFETCH, (message, channel) -> {
                    Envelope envelope = envelope(message);
                    Thread.sleep(delayMs);
                    collector.processed(RideService.ANALYTICS.id(), envelope.eventId(), envelope.createdNanos());
                    channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                }, queue));
            }
            startAndAwait(containers);
            collector.start();
            for (RideEvent event : RideRun.events(events)) {
                template.send("", queue, message(event.toEnvelope(scenarioId, payloadBytes)));
                collector.published();
            }
            while (collector.uniqueCount(RideService.ANALYTICS.id()) < events) {
                Thread.sleep(10);
            }
        } finally {
            containers.forEach(RabbitRideSupport::stop);
            admin.deleteQueue(queue);
            template.destroy();
        }
    }
}
