package com.example.labs.clients;

import com.example.labs.common.Events;
import com.example.labs.common.LabConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Los laboratorios del cliente contra un broker Kafka real embebido (KRaft, en el propio proceso).
 * Así se comprueba que cada laboratorio enseña lo que dice.
 */
class ClientLabsTest {

    static EmbeddedKafkaKraftBroker broker;
    static String bootstrap;

    @BeforeAll
    static void startBroker() throws Exception {
        broker = new EmbeddedKafkaKraftBroker(1, 3);
        // Con un solo broker, el topic interno de transacciones no puede tener las 3 réplicas por defecto:
        // sin esto, initTransactions() se queda esperando InitProducerId hasta el timeout.
        // Es lo mismo que hacen las variables KAFKA_TRANSACTION_STATE_LOG_* del docker-compose.yml.
        broker.brokerProperty("transaction.state.log.replication.factor", "1");
        broker.brokerProperty("transaction.state.log.min.isr", "1");
        broker.afterPropertiesSet();
        bootstrap = broker.getBrokersAsString();
        try (Admin admin = Admin.create(LabConfig.admin(bootstrap))) {
            TopicsLab.createAll(admin);
        }
    }

    @AfterAll
    static void stopBroker() {
        broker.destroy();
    }

    @Test
    void lab02_mismaClaveSiempreVaALaMismaParticion() throws Exception {
        Map<String, List<Integer>> partitions = ProducerLab.sendKeyed(bootstrap, 4);
        partitions.values().forEach(list -> assertThat(new HashSet<>(list)).hasSize(1));
    }

    @Test
    void lab04y09_elConsumidorLeeTodoYElLagQuedaACero() throws Exception {
        ProducerLab.sendKeyed(bootstrap, 2);
        AtomicLong seen = new AtomicLong();
        ConsumerLab.consume(bootstrap, "test-lag", "c1", Duration.ofSeconds(8), false, r -> seen.incrementAndGet());
        assertThat(seen.get()).isGreaterThanOrEqualTo(10);
        try (Admin admin = Admin.create(LabConfig.admin(bootstrap))) {
            Map<TopicPartition, Long> lag = LagLab.lag(admin, "test-lag");
            assertThat(lag).isNotEmpty();
            assertThat(lag.values()).allMatch(l -> l == 0);
        }
    }

    @Test
    void lab05_releeTodoDesdeElPrincipio() throws Exception {
        ProducerLab.sendKeyed(bootstrap, 1);
        assertThat(ReplayLab.replay(bootstrap, Events.ORDERS, null)).isGreaterThanOrEqualTo(5);
    }

    @Test
    void lab06_commitAntesPierdeUnMensajeYCommitDespuesLoDuplica() throws Exception {
        List<String> atMostOnce = DeliverySemanticsLab.simulate(bootstrap, DeliverySemanticsLab.Mode.AT_MOST_ONCE);
        assertThat(atMostOnce).hasSize(9).noneMatch(v -> v.endsWith("-msg-5"));

        List<String> atLeastOnce = DeliverySemanticsLab.simulate(bootstrap, DeliverySemanticsLab.Mode.AT_LEAST_ONCE);
        assertThat(atLeastOnce).hasSize(11);
        assertThat(atLeastOnce.stream().filter(v -> v.endsWith("-msg-5"))).hasSize(2);
    }

    @Test
    void lab07_readCommittedNoVeLaTransaccionAbortada() throws Exception {
        TransactionsLab.Visibility v = TransactionsLab.abortedTransaction(bootstrap);
        assertThat(v.readUncommitted()).isEqualTo(5);
        assertThat(v.readCommitted()).isEqualTo(2);
    }

    @Test
    void lab07_elPipelineExactlyOnceEscribeLosPedidosValidos() throws Exception {
        ProducerLab.sendKeyed(bootstrap, 1);
        long written = TransactionsLab.exactlyOncePipeline(bootstrap, Duration.ofSeconds(10));
        assertThat(written).isGreaterThanOrEqualTo(5);
    }

    @Test
    void lab08_latablaReconstruidaSoloTieneElUltimoValorYRespetaElTombstone() throws Exception {
        CompactionLab.writeUpdates(bootstrap);
        CompactionLab.Snapshot snapshot = CompactionLab.read(bootstrap);
        assertThat(snapshot.latest()).containsEntry("p-1", "{\"precio\":150}").doesNotContainKey("p-3");
    }
}
