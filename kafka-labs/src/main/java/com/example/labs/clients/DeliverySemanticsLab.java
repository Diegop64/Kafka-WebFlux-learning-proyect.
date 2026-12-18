package com.example.labs.clients;

import com.example.labs.common.LabConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.lesson;
import static com.example.labs.common.Console.step;
import static com.example.labs.common.Console.title;

/**
 * Lab 06 · Semánticas de entrega: "como mucho una vez" frente a "al menos una vez".
 *
 * <p>Se escriben 10 mensajes. Un consumidor los procesa y se "cae" a mitad del mensaje 5.
 * Después arranca otro consumidor del mismo grupo y sigue desde el último offset confirmado.
 * La única diferencia entre los dos modos es si el commit va ANTES o DESPUÉS de procesar.
 * Guía: docs/04-semanticas-y-transacciones.md
 */
public final class DeliverySemanticsLab {

    public enum Mode { AT_MOST_ONCE, AT_LEAST_ONCE }

    private static final int CRASH_AT = 5;

    private DeliverySemanticsLab() {
    }

    /** Devuelve la lista de mensajes procesados con éxito, en orden, contando ambas "vidas" del consumidor. */
    public static List<String> simulate(String bootstrap, Mode mode) throws Exception {
        String topic = TopicsLab.SEMANTICS;
        String runId = UUID.randomUUID().toString().substring(0, 8);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(LabConfig.producer(bootstrap))) {
            for (int i = 0; i < 10; i++) {
                producer.send(new ProducerRecord<>(topic, runId, runId + "-msg-" + i)).get();
            }
        }

        String group = "semantics-" + mode + "-" + runId;
        List<String> processed = new ArrayList<>();
        boolean crashed = false;
        // Primera vida: se cae en el mensaje 5. Segunda vida: termina.
        for (int life = 1; life <= 2; life++) {
            Properties props = LabConfig.consumer(bootstrap, group);
            props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
                consumer.subscribe(List.of(topic));
                Instant deadline = Instant.now().plusSeconds(20);
                int seenThisRun = 0;
                lifeLoop:
                while (Instant.now().isBefore(deadline) && seenThisRun < 10) {
                    for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                        if (!record.key().equals(runId)) {
                            continue;   // mensajes de ejecuciones anteriores del laboratorio
                        }
                        seenThisRun++;
                        Map<TopicPartition, OffsetAndMetadata> next = Map.of(
                                new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1));

                        if (mode == Mode.AT_MOST_ONCE) {
                            consumer.commitSync(next);                    // 1) confirmar
                        }
                        boolean crashHere = !crashed && record.value().endsWith("-msg-" + CRASH_AT);
                        if (crashHere && mode == Mode.AT_MOST_ONCE) {
                            crashed = true;                               // 2) caída ANTES de procesar
                            info("vida %d: CAÍDA procesando %s (ya estaba confirmado)", life, record.value());
                            break lifeLoop;
                        }
                        processed.add(record.value());                    // procesar
                        info("vida %d: procesado %s", life, record.value());
                        if (crashHere) {
                            crashed = true;                               // caída DESPUÉS de procesar, antes del commit
                            info("vida %d: CAÍDA después de procesar %s (aún sin confirmar)", life, record.value());
                            break lifeLoop;
                        }
                        if (mode == Mode.AT_LEAST_ONCE) {
                            consumer.commitSync(next);                    // confirmar después de procesar
                        }
                        if (record.value().endsWith("-msg-9")) {
                            break lifeLoop;                               // último mensaje: fin de esta vida
                        }
                    }
                }
            }
        }
        return processed;
    }

    public static void run(String bootstrap) throws Exception {
        title("Lab 06 · Como mucho una vez frente a al menos una vez");

        step("A) Como mucho una vez: commit ANTES de procesar");
        List<String> atMost = simulate(bootstrap, Mode.AT_MOST_ONCE);
        info("procesados: %d de 10", atMost.size());
        lesson("El mensaje 5 se PERDIÓ: estaba confirmado, pero el consumidor cayó antes de procesarlo.");

        step("B) Al menos una vez: commit DESPUÉS de procesar");
        List<String> atLeast = simulate(bootstrap, Mode.AT_LEAST_ONCE);
        info("procesados: %d (de 10 mensajes distintos)", atLeast.size());
        lesson("El mensaje 5 se procesó DOS veces: se hizo el trabajo pero no se llegó a confirmar.");
        lesson("Lo habitual en producción es B + consumidor idempotente (ignorar duplicados por id).");
    }
}
