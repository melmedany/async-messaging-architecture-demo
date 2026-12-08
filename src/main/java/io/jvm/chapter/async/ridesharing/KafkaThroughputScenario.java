package io.jvm.chapter.async.ridesharing;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.RideService;
import io.jvm.chapter.async.common.model.RunContext;
import io.jvm.chapter.async.common.model.Scenario;
import io.jvm.chapter.async.common.workload.RideWorkload;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Throughput behavior on Kafka: a burst of events is published at once to a three-partition topic, spread evenly
 * over the partitions; the three services each read it in their own consumer group with no simulated work.
 */
@Component
public class KafkaThroughputScenario implements Scenario {

    private final String bootstrapServers;

    public KafkaThroughputScenario(@Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    @Override
    public String id() {
        return Criteria.THROUGHPUT;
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
        int events = ctx.messagesOr(w.throughputEvents());
        RunCollector collector = ctx.collector();
        ctx.config().put("events", events);
        ctx.config().put("services", RideService.values().length);
        ctx.narrator().say("burst of " + events + " events to 3 services, no simulated work");
        KafkaRideSupport.fanOut(collector, bootstrapServers, "ride-throughput", id(), events, w.payloadBytes());
        collector.measure(Criteria.DURATION_MS, collector.durationMs());
        collector.measure(Criteria.AVG_LATENCY_MS, collector.avgLatencyMs());
        collector.measure(Criteria.P95_LATENCY_MS, collector.p95LatencyMs());
        ctx.narrator().say("done in " + Math.round(collector.durationMs()) + " ms");
        return RideChecks.everyServiceHandledEverything(events, collector);
    }
}
