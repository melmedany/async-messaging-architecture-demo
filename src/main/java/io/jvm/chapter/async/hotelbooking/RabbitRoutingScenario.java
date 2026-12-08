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
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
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
 * Routing flexibility on RabbitMQ: a topic exchange routes each task type to the queue of the one handler that needs
 * it, so the broker does the filtering and no handler receives a task it must discard.
 */
@Component
public class RabbitRoutingScenario implements Scenario {

    private static final String EXCHANGE = "hotel.routing";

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
        return HotelRun.USE_CASE;
    }

    @Override
    public String broker() {
        return Broker.RABBITMQ;
    }

    @Override
    public List<Check> run(RunContext ctx) throws Exception {
        HotelWorkload w = HotelWorkload.defaults();
        int bookings = HotelRun.bookings(ctx.messagesOr(w.routingTasks()));
        int tasks = bookings * TaskType.values().length;
        RunCollector collector = ctx.collector();
        ctx.config().put("tasks", tasks);
        ctx.config().put("handlers", TaskType.values().length);

        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        AtomicLong received = new AtomicLong();
        List<SimpleMessageListenerContainer> handlers = new ArrayList<>();
        List<String> queues = new ArrayList<>();
        admin.deleteExchange(EXCHANGE);
        TopicExchange exchange = new TopicExchange(EXCHANGE, true, false);
        admin.declareExchange(exchange);
        try {
            for (TaskType type : TaskType.values()) {
                String queue = "hotel.routing." + type.name().toLowerCase().replace('_', '-');
                queues.add(queue);
                admin.deleteQueue(queue);
                Queue declared = QueueBuilder.durable(queue).build();
                admin.declareQueue(declared);
                admin.declareBinding(BindingBuilder.bind(declared).to(exchange).with(routingKey(type)));
                handlers.add(RabbitHotelSupport.consumer(connectionFactory, RabbitHotelSupport.PREFETCH, (message, channel) -> {
                    received.incrementAndGet();
                    Envelope envelope = RabbitHotelSupport.envelope(message);
                    if (BookingTask.from(envelope).type() == type) {
                        collector.processed(type.name(), envelope.eventId(), envelope.createdNanos());
                    }
                    channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                }, queue));
            }
            RabbitHotelSupport.startAndAwait(handlers);
            ctx.narrator().say("3 handlers ready, publishing " + tasks + " tasks");

            collector.start();
            for (BookingTask task : BookingTask.allFor(bookings)) {
                template.send(EXCHANGE, routingKey(task.type()),
                        RabbitHotelSupport.message(task.toEnvelope(id(), w.payloadBytes())));
                collector.published();
            }
            while (received.get() < tasks) {
                Thread.sleep(10);
            }
            ctx.narrator().say("handlers received " + received.get() + " messages for " + tasks + " tasks");
        } finally {
            handlers.forEach(RabbitHotelSupport::stop);
            queues.forEach(admin::deleteQueue);
            admin.deleteExchange(EXCHANGE);
            template.destroy();
        }

        long needed = collector.totalUnique();
        collector.measure(Criteria.NEEDED, needed);
        collector.measure(Criteria.RECEIVED, received.get());
        collector.measure(Criteria.DISCARDED, received.get() - needed);
        return RoutingChecks.of(bookings, collector, received.get(), tasks);
    }

    private static String routingKey(TaskType type) {
        return "task." + type.name().toLowerCase().replace('_', '-');
    }
}
