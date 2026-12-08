package io.jvm.chapter.async.runner;

import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.RunContext;
import io.jvm.chapter.async.common.model.Scenario;
import io.jvm.chapter.async.common.reporting.ResultRecord;
import io.jvm.chapter.async.common.reporting.ResultStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

import java.net.ConnectException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ScenarioRunnerTest {

    @TempDir
    Path dir;

    interface Body {
        List<Check> run(RunContext ctx) throws Exception;
    }

    static Scenario fake(String useCase, String broker, Body body) {
        return fake(useCase, "routing", broker, body);
    }

    static Scenario fake(String useCase, String criterion, String broker, Body body) {
        return new Scenario() {
            public String id() { return criterion; }
            public String useCase() { return useCase; }
            public String broker() { return broker; }
            public List<Check> run(RunContext ctx) throws Exception { return body.run(ctx); }
        };
    }

    ScenarioRunner runner(Duration timeout, Scenario... scenarios) {
        DefaultListableBeanFactory factory = new DefaultListableBeanFactory();
        for (int i = 0; i < scenarios.length; i++) {
            factory.registerSingleton("scenario" + i, scenarios[i]);
        }
        return new ScenarioRunner(factory.getBeanProvider(Scenario.class), new ResultStore(dir.resolve("r.jsonl")), timeout);
    }

    static Body passing() {
        return ctx -> {
            ctx.collector().published();
            Criteria.find("routing").orElseThrow().measures().forEach(m -> ctx.collector().measure(m, 1));
            ctx.config().put("messages", ctx.messagesOr(5));
            return List.of(Check.of("ok", true, "fine"));
        };
    }

    @Test
    void runsBothBrokersInOrderAndStoresEachRun() {
        ScenarioRunner runner = runner(Duration.ofSeconds(5),
                fake("hotel", Broker.KAFKA, passing()), fake("hotel", Broker.RABBITMQ, passing()));
        List<ResultRecord> records = runner.run("hotel", Broker.BOTH, "all", 7);
        assertThat(records).extracting(ResultRecord::broker).containsExactly(Broker.RABBITMQ, Broker.KAFKA);
        assertThat(records).allSatisfy(r -> {
            assertThat(r.status()).isEqualTo(ResultRecord.PASSED);
            assertThat(r.useCase()).isEqualTo("hotel");
            assertThat(r.config()).containsEntry("messages", 7);
        });
        assertThat(new ResultStore(dir.resolve("r.jsonl")).readAll()).hasSize(2);
    }

    @Test
    void brokerOptionSelectsOneScenario() {
        ScenarioRunner runner = runner(Duration.ofSeconds(5),
                fake("hotel", Broker.RABBITMQ, passing()), fake("hotel", Broker.KAFKA, passing()));
        assertThat(runner.run("all", Broker.KAFKA, "all", null)).extracting(ResultRecord::broker).containsExactly(Broker.KAFKA);
    }

    @Test
    void unknownScenarioAndBrokerAreRejected() {
        ScenarioRunner runner = runner(Duration.ofSeconds(5), fake("hotel", Broker.RABBITMQ, passing()));
        assertThatThrownBy(() -> runner.run("flights", Broker.BOTH, "all", null))
                .isInstanceOf(RunnerException.class).hasMessageContaining("unknown scenario 'flights'");
        assertThatThrownBy(() -> runner.run("hotel", "pulsar", "all", null))
                .isInstanceOf(RunnerException.class).hasMessageContaining("unknown broker 'pulsar'");
    }

    @Test
    void criterionOptionSelectsScenariosAndKeepsDashboardOrder() {
        ScenarioRunner runner = runner(Duration.ofSeconds(5),
                fake("hotel", "scaling", Broker.KAFKA, scalingMeasures()),
                fake("hotel", "routing", Broker.KAFKA, passing()),
                fake("hotel", "routing", Broker.RABBITMQ, passing()),
                fake("hotel", "scaling", Broker.RABBITMQ, scalingMeasures()));
        assertThat(runner.run("hotel", Broker.BOTH, "all", null))
                .extracting(r -> r.scenario() + "/" + r.broker())
                .containsExactly("routing/rabbitmq", "routing/kafka", "scaling/rabbitmq", "scaling/kafka");
        assertThat(runner.run("hotel", Broker.BOTH, "scaling", null))
                .extracting(ResultRecord::scenario).containsExactly("scaling", "scaling");
        assertThatThrownBy(() -> runner.run("hotel", Broker.BOTH, "latency", null))
                .isInstanceOf(RunnerException.class).hasMessageContaining("unknown criterion 'latency'");
        assertThatThrownBy(() -> runner.run("hotel", Broker.BOTH, "retention", null))
                .isInstanceOf(RunnerException.class).hasMessageContaining("not present on this branch");
    }

    @Test
    void runFailsWhenTheMeasuresDoNotMatchTheCriterion() {
        ScenarioRunner runner = runner(Duration.ofSeconds(5), fake("hotel", Broker.RABBITMQ, ctx -> {
            ctx.collector().measure("needed", 90);
            return List.of(Check.of("ok", true, "fine"));
        }));
        ResultRecord record = runner.run("hotel", Broker.BOTH, "all", null).get(0);
        assertThat(record.status()).isEqualTo(ResultRecord.FAILED);
        assertThat(record.checks()).anySatisfy(c -> {
            assertThat(c.name()).isEqualTo("reports the criterion measures");
            assertThat(c.passed()).isFalse();
        });
    }

    static Body scalingMeasures() {
        return ctx -> {
            ctx.collector().measure("oneMs", 3);
            ctx.collector().measure("threeMs", 1);
            return List.of(Check.of("ok", true, "fine"));
        };
    }

    @Test
    void useCaseMissingOnThisBranchGivesClearMessage() {
        ScenarioRunner runner = runner(Duration.ofSeconds(5), fake("hotel", Broker.RABBITMQ, passing()));
        assertThatThrownBy(() -> runner.run("ride", Broker.BOTH, "all", null))
                .isInstanceOf(RunnerException.class).hasMessageContaining("not present on this branch");
    }

    @Test
    void hangingScenarioFailsAtTheTimeout() {
        ScenarioRunner runner = runner(Duration.ofMillis(300), fake("hotel", Broker.RABBITMQ, ctx -> {
            Thread.sleep(60_000);
            return List.of();
        }));
        List<ResultRecord> records = runner.run("hotel", Broker.BOTH, "all", null);
        assertThat(records.get(0).status()).isEqualTo(ResultRecord.FAILED);
        assertThat(records.get(0).checks().get(0).name()).isEqualTo("finished in time");
    }

    @Test
    void exceptionAndFailedCheckBothMarkTheRunFailed() {
        ScenarioRunner runner = runner(Duration.ofSeconds(5),
                fake("hotel", Broker.RABBITMQ, ctx -> {
                    throw new ConnectException("Connection refused");
                }),
                fake("hotel", Broker.KAFKA, ctx -> List.of(Check.equal("count", 90, 80))));
        List<ResultRecord> records = runner.run("hotel", Broker.BOTH, "all", null);
        assertThat(records).extracting(ResultRecord::status).containsOnly(ResultRecord.FAILED);
        assertThat(records.get(0).checks().get(0).detail()).contains("broker not reachable");
        assertThat(records.get(1).checks().get(0).detail()).isEqualTo("expected 90, actual 80");
    }
}
