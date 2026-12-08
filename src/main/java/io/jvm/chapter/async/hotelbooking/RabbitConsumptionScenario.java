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
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Consumption model on RabbitMQ: a delivered but unacknowledged task goes back to the queue as soon as its worker's
 * channel closes, and any free worker takes it. The broker does the redelivery.
 */
@Component
public class RabbitConsumptionScenario implements Scenario {

    private static final String QUEUE = "hotel.consumption.tasks";
    private static final long WORK_DELAY_MS = 50;

    private final ConnectionFactory connectionFactory;

    public RabbitConsumptionScenario(ConnectionFactory connectionFactory) {
        this.connectionFactory = connectionFactory;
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
        return Broker.RABBITMQ;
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

        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        RabbitHotelSupport.freshQueue(admin, QUEUE);
        List<SimpleMessageListenerContainer> workers = new ArrayList<>();
        List<String> names = new ArrayList<>();
        try {
            for (int i = 1; i <= w.workers(); i++) {
                String name = "worker-" + i;
                names.add(name);
                workers.add(RabbitHotelSupport.consumer(connectionFactory, 5, (message, channel) -> {
                    if (state.isFenced(name)) {
                        return; // the held worker acknowledges nothing more
                    }
                    Envelope envelope = RabbitHotelSupport.envelope(message);
                    Thread.sleep(WORK_DELAY_MS);
                    if (state.handled(name, envelope)) {
                        channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                    } else {
                        ctx.narrator().say(name + " holds " + envelope.eventId() + " unacknowledged");
                    }
                }, QUEUE));
            }
            RabbitHotelSupport.startAndAwait(workers);
            collector.start();
            for (BookingTask task : BookingTask.allFor(bookings)) {
                template.send("", QUEUE, RabbitHotelSupport.message(task.toEnvelope(id(), w.payloadBytes())));
                collector.published();
            }
            ctx.narrator().say("published " + tasks + " tasks to " + w.workers() + " workers");

            while (!(state.recovered() && collector.totalUnique() >= tasks)) {
                if (state.holdElapsed() && state.claimStop()) {
                    int victim = names.indexOf(state.victim());
                    RabbitHotelSupport.stop(workers.get(victim));
                    state.markStopped();
                    ctx.narrator().say(state.victim() + " stopped, the broker requeues its unacknowledged tasks");
                }
                Thread.sleep(10);
            }
            ctx.narrator().say("held task redone after " + Math.round(state.recoveryMs()) + " ms");
        } finally {
            workers.forEach(RabbitHotelSupport::stop);
            admin.deleteQueue(QUEUE);
            template.destroy();
        }
        return state.finish(tasks, bookings);
    }
}
