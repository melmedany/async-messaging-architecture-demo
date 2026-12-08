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
 * Message retention on RabbitMQ: an acknowledged task is removed from its queue, so a consumer that subscribes after
 * the tasks were handled (a new queue bound to the exchange) finds nothing to read.
 */
@Component
public class RabbitRetentionScenario implements Scenario {

    private static final String EXCHANGE = "hotel.retention";
    private static final String QUEUE = "hotel.retention.tasks";
    private static final String LATE_QUEUE = "hotel.retention.late";

    private final ConnectionFactory connectionFactory;

    public RabbitRetentionScenario(ConnectionFactory connectionFactory) {
        this.connectionFactory = connectionFactory;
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
        return Broker.RABBITMQ;
    }

    @Override
    public List<Check> run(RunContext ctx) throws Exception {
        HotelWorkload w = HotelWorkload.defaults();
        int bookings = HotelRun.bookings(ctx.messagesOr(w.retentionTasks()));
        int tasks = bookings * 3;
        RunCollector collector = ctx.collector();
        ctx.config().put("tasks", tasks);
        ctx.config().put("workers", w.workers());

        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        AtomicLong acked = new AtomicLong();
        AtomicLong late = new AtomicLong();
        List<SimpleMessageListenerContainer> containers = new ArrayList<>();
        admin.deleteExchange(EXCHANGE);
        TopicExchange exchange = new TopicExchange(EXCHANGE, true, false);
        admin.declareExchange(exchange);
        RabbitHotelSupport.freshQueue(admin, QUEUE);
        admin.declareBinding(BindingBuilder.bind(new Queue(QUEUE, true)).to(exchange).with("task.#"));
        try {
            for (int i = 0; i < w.workers(); i++) {
                containers.add(RabbitHotelSupport.consumer(connectionFactory, RabbitHotelSupport.PREFETCH, (message, channel) -> {
                    Envelope envelope = RabbitHotelSupport.envelope(message);
                    Thread.sleep(w.delayMs());
                    collector.processed(HotelRun.SERVICE, envelope.eventId(), envelope.createdNanos());
                    channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                    acked.incrementAndGet();
                }, QUEUE));
            }
            RabbitHotelSupport.startAndAwait(containers);
            collector.start();
            for (BookingTask task : BookingTask.allFor(bookings)) {
                template.send(EXCHANGE, "task." + task.type().name().toLowerCase().replace('_', '-'),
                        RabbitHotelSupport.message(task.toEnvelope(id(), w.payloadBytes())));
                collector.published();
            }
            while (acked.get() < tasks) {
                Thread.sleep(10);
            }
            ctx.narrator().say("all " + tasks + " tasks done and acknowledged, a late consumer joins");

            RabbitHotelSupport.freshQueue(admin, LATE_QUEUE);
            admin.declareBinding(BindingBuilder.bind(new Queue(LATE_QUEUE, true)).to(exchange).with("task.#"));
            SimpleMessageListenerContainer lateConsumer = RabbitHotelSupport.consumer(connectionFactory,
                    RabbitHotelSupport.PREFETCH, (message, channel) -> {
                        late.incrementAndGet();
                        channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                    }, LATE_QUEUE);
            containers.add(lateConsumer);
            RabbitHotelSupport.startAndAwait(List.of(lateConsumer));
            long end = System.nanoTime() + HotelRun.LATE_WINDOW_MS * 1_000_000;
            while (late.get() < tasks && System.nanoTime() < end) {
                Thread.sleep(20);
            }
            ctx.narrator().say("the late consumer can read " + late.get() + " of " + tasks + " tasks");
        } finally {
            containers.forEach(RabbitHotelSupport::stop);
            admin.deleteQueue(QUEUE);
            admin.deleteQueue(LATE_QUEUE);
            admin.deleteExchange(EXCHANGE);
            template.destroy();
        }

        collector.measure(Criteria.PROCESSED, collector.totalUnique());
        collector.measure(Criteria.READABLE_BY_LATE_JOINER, late.get());
        return List.of(
                Check.of("every task was processed once", collector.uniqueIds(HotelRun.SERVICE).equals(HotelRun.expectedIds(bookings))
                        && collector.totalDuplicates() == 0, collector.totalUnique() + " of " + tasks + " tasks"),
                Check.equal("tasks acknowledged before the late joiner", (long) tasks, acked.get()));
    }
}
