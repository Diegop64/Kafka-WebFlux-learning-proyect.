package com.example.labs.clients;

import com.example.labs.common.Events;
import com.example.labs.common.Json;
import com.example.labs.common.LabConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.lesson;
import static com.example.labs.common.Console.step;
import static com.example.labs.common.Console.title;

/**
 * Lab 07 · Transacciones y exactly-once.
 * <ol>
 *   <li>Una transacción abortada: los consumidores read_committed no ven sus mensajes; read_uncommitted sí.</li>
 *   <li>Leer-procesar-escribir exactamente una vez: consumir de lab-orders, escribir en lab-orders-validated y
 *       confirmar el offset leído DENTRO de la misma transacción.</li>
 * </ol>
 * Guía: docs/04-semanticas-y-transacciones.md
 */
public final class TransactionsLab {

    private TransactionsLab() {
    }

    public record Visibility(long readUncommitted, long readCommitted) {
    }

    private static KafkaProducer<String, String> transactional(String bootstrap, String txId) {
        Properties props = LabConfig.producer(bootstrap);
        // transactional.id identifica al productor entre reinicios: si arranca otro con el mismo id,
        // el antiguo queda "vallado" (fenced) y no puede escribir más. Así no hay dos escritores zombis.
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, txId);
        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        producer.initTransactions();
        return producer;
    }

    /** Escribe 3 mensajes en una transacción que se aborta y 2 en otra que se confirma; cuenta lo que ve cada consumidor. */
    public static Visibility abortedTransaction(String bootstrap) throws Exception {
        String runId = UUID.randomUUID().toString().substring(0, 8);
        try (KafkaProducer<String, String> producer = transactional(bootstrap, "lab-tx-" + runId)) {
            producer.beginTransaction();
            for (int i = 0; i < 3; i++) {
                producer.send(new ProducerRecord<>(TopicsLab.TX, runId, "abortado-" + i));
            }
            producer.flush();                  // ya están en el log del broker...
            producer.abortTransaction();       // ...pero marcados como abortados

            producer.beginTransaction();
            for (int i = 0; i < 2; i++) {
                producer.send(new ProducerRecord<>(TopicsLab.TX, runId, "confirmado-" + i));
            }
            producer.commitTransaction();
        }
        return new Visibility(count(bootstrap, runId, "read_uncommitted"), count(bootstrap, runId, "read_committed"));
    }

    private static long count(String bootstrap, String runId, String isolation) {
        Properties props = LabConfig.consumer(bootstrap, null);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolation);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            TopicPartition tp = new TopicPartition(TopicsLab.TX, 0);
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            long end = consumer.endOffsets(List.of(tp)).get(tp);
            long count = 0;
            Instant deadline = Instant.now().plusSeconds(15);
            while (consumer.position(tp) < end && Instant.now().isBefore(deadline)) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(300))) {
                    if (runId.equals(r.key())) {
                        count++;
                    }
                }
            }
            return count;
        }
    }

    /**
     * Bucle leer-procesar-escribir con exactly-once. Valida pedidos de lab-orders y escribe los válidos en
     * lab-orders-validated. Devuelve cuántos escribió.
     */
    public static long exactlyOncePipeline(String bootstrap, Duration maxDuration) {
        String group = "lab-eos-validator";
        Properties consumerProps = LabConfig.consumer(bootstrap, group);
        // Solo leemos datos confirmados, y el commit de offsets lo hace la transacción, no el consumidor.
        consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        long written = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
             KafkaProducer<String, String> producer = transactional(bootstrap, "lab-eos-validator-1")) {
            consumer.subscribe(List.of(Events.ORDERS));
            Instant deadline = Instant.now().plus(maxDuration);
            while (Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    continue;
                }
                producer.beginTransaction();
                try {
                    Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
                    for (ConsumerRecord<String, String> record : records) {
                        Events.Order order = parse(record.value());
                        if (order != null && order.quantity() > 0) {
                            producer.send(new ProducerRecord<>(TopicsLab.VALIDATED, record.key(), record.value()));
                            written++;
                        }
                        offsets.put(new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1));
                    }
                    // La clave del exactly-once: el progreso del consumidor se confirma en la MISMA transacción
                    // que los mensajes escritos. O se confirma todo, o nada.
                    producer.sendOffsetsToTransaction(offsets, consumer.groupMetadata());
                    producer.commitTransaction();
                } catch (KafkaException e) {
                    producer.abortTransaction();
                    // Volver a leer desde lo último confirmado: al abortar, nada de esta vuelta se ha hecho.
                    consumer.committed(consumer.assignment()).forEach((tp, om) -> {
                        if (om != null) {
                            consumer.seek(tp, om.offset());
                        } else {
                            consumer.seekToBeginning(List.of(tp));
                        }
                    });
                }
            }
        }
        return written;
    }

    private static Events.Order parse(String json) {
        try {
            return Json.read(json, Events.Order.class);
        } catch (RuntimeException e) {
            return null;   // en lab-orders también hay mensajes de texto de otros labs
        }
    }

    public static void run(String bootstrap) throws Exception {
        title("Lab 07 · Transacciones y exactly-once");

        step("1. Transacción abortada: ¿quién ve qué?");
        Visibility v = abortedTransaction(bootstrap);
        info("read_uncommitted ve %d mensajes; read_committed ve %d", v.readUncommitted(), v.readCommitted());
        lesson("Los mensajes abortados SÍ están en el log, pero read_committed los salta.");

        step("2. Leer-procesar-escribir exactamente una vez durante 15 segundos");
        info("Lanza mientras tanto el lab 02 o el generador (10-generator) para que haya pedidos que validar.");
        long written = exactlyOncePipeline(bootstrap, Duration.ofSeconds(15));
        info("Escritos %d pedidos válidos en %s", written, TopicsLab.VALIDATED);
        lesson("Si este proceso cae a mitad, al reiniciar no habrá duplicados en la salida ni pedidos perdidos.");
        lesson("Esto solo cubre Kafka → Kafka. Si escribes en una base de datos, necesitas idempotencia allí.");
    }
}
