package com.example.labs.clients;

import com.example.labs.common.Events;
import com.example.labs.common.LabConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.function.Consumer;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.lesson;
import static com.example.labs.common.Console.title;

/**
 * Lab 04 · El consumidor: bucle de poll, grupos, commit manual, rebalanceos y cierre ordenado.
 *
 * <p>Arráncalo en 2 o 3 terminales a la vez con el mismo grupo y distinto nombre:
 * verás cómo se reparten las 3 particiones y cómo se redistribuyen al parar uno (Ctrl+C).
 * Guía: docs/03-consumidor.md
 */
public final class ConsumerLab {

    private ConsumerLab() {
    }

    /**
     * Consume hasta que pasa {@code maxDuration} o alguien llama a {@code consumer.wakeup()}.
     * Devuelve cuántos mensajes procesó.
     */
    public static long consume(String bootstrap, String groupId, String name, Duration maxDuration,
                               boolean newRebalanceProtocol, Consumer<ConsumerRecord<String, String>> processor) {
        Properties props = LabConfig.consumer(bootstrap, groupId);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, name);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        if (newRebalanceProtocol) {
            // KIP-848 (GA en Kafka 4.0): el broker coordina la asignación de forma incremental.
            props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
        }

        long processed = 0;
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        Thread mainThread = Thread.currentThread();
        // Ctrl+C: wakeup() es el ÚNICO método del consumidor seguro desde otro hilo.
        // Hace que el poll() en curso lance WakeupException y salgamos del bucle limpiamente.
        Thread hook = new Thread(() -> {
            consumer.wakeup();
            try {
                mainThread.join(5_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        });
        Runtime.getRuntime().addShutdownHook(hook);

        try {
            consumer.subscribe(List.of(Events.ORDERS), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    // Última oportunidad de confirmar lo procesado antes de perder estas particiones.
                    info("[%s] REVOCADAS %s", name, partitions);
                    consumer.commitSync();
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    info("[%s] ASIGNADAS %s", name, partitions);
                }
            });

            Instant deadline = Instant.now().plus(maxDuration);
            while (Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    processor.accept(record);
                    processed++;
                }
                if (!records.isEmpty()) {
                    // Commit manual DESPUÉS de procesar = "al menos una vez".
                    consumer.commitSync();
                }
            }
        } catch (WakeupException e) {
            info("[%s] wakeup recibido: cerrando", name);
        } finally {
            try {
                consumer.commitSync();
            } catch (Exception ignored) {
                // Si no tenemos particiones asignadas no hay nada que confirmar.
            }
            consumer.close();   // avisa al grupo de que nos vamos: rebalanceo inmediato, sin esperar timeouts
            try {
                Runtime.getRuntime().removeShutdownHook(hook);
            } catch (IllegalStateException ignored) {
                // La JVM ya se está cerrando.
            }
        }
        return processed;
    }

    public static void run(String bootstrap, String groupId, String name, boolean newProtocol) {
        title("Lab 04 · Consumidor '" + name + "' en el grupo '" + groupId + "'"
                + (newProtocol ? " (protocolo KIP-848)" : ""));
        info("Ctrl+C para parar. Lanza otra instancia con otro nombre y mira el rebalanceo.");
        long total = consume(bootstrap, groupId, name, Duration.ofDays(1), newProtocol, record ->
                info("[%s] p%d@%-5d clave=%-8s %s", name, record.partition(), record.offset(), record.key(),
                        record.value().length() > 60 ? record.value().substring(0, 60) + "…" : record.value()));
        lesson("Procesados " + total + " mensajes. El offset confirmado se guarda en __consumer_offsets.");
    }
}
