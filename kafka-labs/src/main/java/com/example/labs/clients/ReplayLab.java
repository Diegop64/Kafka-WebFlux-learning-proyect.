package com.example.labs.clients;

import com.example.labs.common.Events;
import com.example.labs.common.LabConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.lesson;
import static com.example.labs.common.Console.step;
import static com.example.labs.common.Console.title;

/**
 * Lab 05 · Releer la historia: assign() sin grupo, seekToBeginning y búsqueda por fecha (offsetsForTimes).
 * Es lo que harías para reprocesar tras corregir un bug. Guía: docs/03-consumidor.md
 */
public final class ReplayLab {

    private ReplayLab() {
    }

    /**
     * Lee todo lo que hay desde {@code since} (o desde el principio si es null) hasta el final actual.
     * Devuelve cuántos mensajes había.
     */
    public static long replay(String bootstrap, String topic, Instant since) {
        // Sin group.id: no hay grupo, no hay commits, no hay rebalanceos. Tú decides dónde leer.
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(LabConfig.consumer(bootstrap, null))) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition())).toList();
            consumer.assign(partitions);

            if (since == null) {
                consumer.seekToBeginning(partitions);
            } else {
                Map<TopicPartition, Long> query = new HashMap<>();
                partitions.forEach(tp -> query.put(tp, since.toEpochMilli()));
                Map<TopicPartition, OffsetAndTimestamp> found = consumer.offsetsForTimes(query);
                for (TopicPartition tp : partitions) {
                    OffsetAndTimestamp ot = found.get(tp);
                    if (ot == null) {
                        consumer.seekToEnd(List.of(tp));          // nada tan reciente en esta partición
                    } else {
                        consumer.seek(tp, ot.offset());
                    }
                }
            }

            // Foto del final ANTES de empezar: leemos hasta ahí y paramos (el topic puede seguir creciendo).
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            long count = 0;
            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
                for (ConsumerRecord<String, String> ignored : consumer.poll(Duration.ofMillis(500))) {
                    count++;
                }
            }
            return count;
        }
    }

    public static void run(String bootstrap, int minutes) {
        title("Lab 05 · Releer la historia de " + Events.ORDERS);
        step("1. Desde el principio");
        info("%d mensajes", replay(bootstrap, Events.ORDERS, null));
        step("2. Solo los de los últimos " + minutes + " minutos (offsetsForTimes)");
        info("%d mensajes", replay(bootstrap, Events.ORDERS, Instant.now().minus(Duration.ofMinutes(minutes))));
        lesson("Kafka guarda los mensajes aunque ya se hayan leído: releer es mover la posición, nada más.");
        lesson("Con un grupo existente, lo mismo se hace con: kafka-consumer-groups.sh --reset-offsets (docs/10).");
    }
}
