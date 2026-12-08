package io.jvm.chapter.async.comparison;

import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.reporting.ResultRecord;
import io.jvm.chapter.async.runner.RunnerException;
import io.jvm.chapter.async.runner.ScenarioRunner;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Needs healthy RabbitMQ and Kafka: {@code docker compose up -d --wait}, then {@code ./mvnw test -Pintegration}. */
@Tag("integration")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@TestPropertySource(properties = "demo.results-file=target/integration-results.jsonl")
class HotelBookingComparisonTest {

    @Autowired
    ScenarioRunner runner;

    @Test
    void allFiveCriteriaPassOnBothBrokersWithTheSameMeasures() {
        List<ResultRecord> records = runner.run("hotel", Broker.BOTH, "all", 60);

        assertThat(records).hasSize(10);
        assertThat(records).extracting(ResultRecord::scenario)
                .containsExactly("routing", "routing", "retention", "retention", "consumption", "consumption",
                        "throughput", "throughput", "scaling", "scaling");
        assertThat(records).allSatisfy(r -> {
            assertThat(r.status()).as(r.scenario() + " on " + r.broker() + " " + r.checks()).isEqualTo(ResultRecord.PASSED);
            assertThat(r.useCase()).isEqualTo("hotel");
        });
        for (int i = 0; i < records.size(); i += 2) {
            assertThat(measures(records.get(i)).keySet()).as(records.get(i).scenario())
                    .isEqualTo(measures(records.get(i + 1)).keySet());
        }
    }

    @Test
    void routingAndRetentionDifferBetweenTheBrokers() {
        ResultRecord rabbitRouting = single("routing", Broker.RABBITMQ);
        ResultRecord kafkaRouting = single("routing", Broker.KAFKA);
        assertThat(value(rabbitRouting, Criteria.DISCARDED)).isZero();
        assertThat(value(kafkaRouting, Criteria.DISCARDED)).isEqualTo(2 * value(kafkaRouting, Criteria.NEEDED));

        assertThat(value(single("retention", Broker.RABBITMQ), Criteria.READABLE_BY_LATE_JOINER)).isZero();
        ResultRecord kafkaRetention = single("retention", Broker.KAFKA);
        assertThat(value(kafkaRetention, Criteria.READABLE_BY_LATE_JOINER))
                .isEqualTo(value(kafkaRetention, Criteria.PROCESSED));
    }

    @Test
    void rideSharingIsNotOnThisBranch() {
        assertThatThrownBy(() -> runner.run("ride", Broker.BOTH, "all", null))
                .isInstanceOf(RunnerException.class).hasMessageContaining("not present on this branch");
    }

    private ResultRecord single(String criterion, String broker) {
        return runner.run("hotel", broker, criterion, 60).get(0);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> measures(ResultRecord record) {
        return (Map<String, Object>) record.metrics().get("measures");
    }

    private static double value(ResultRecord record, String measure) {
        return ((Number) measures(record).get(measure)).doubleValue();
    }
}
