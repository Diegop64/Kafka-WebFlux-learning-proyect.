package com.example.labs.clients;

import com.example.labs.common.LabConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.lesson;
import static com.example.labs.common.Console.sleep;
import static com.example.labs.common.Console.step;
import static com.example.labs.common.Console.title;

/**
 * Lab 08 · Topics compactados y tombstones.
 *
 * <p>Se escriben muchos cambios de precio para 3 productos y se borra uno con un tombstone (valor null).
 * Tras la compactación, el topic conserva como mínimo el último valor de cada clave.
 * La compactación es asíncrona y nunca toca el segmento activo: por eso el topic lab-prices usa
 * segment.ms=10 s y el laboratorio espera y escribe un mensaje extra para "cerrar" el segmento.
 * Guía: docs/05-compactacion.md
 */
public final class CompactionLab {

    public static final String TOPIC = "lab-prices";

    private CompactionLab() {
    }

    public record Snapshot(long records, Map<String, String> latest) {
    }

    /** Lee el topic entero y construye la "tabla" clave → último valor (null = borrado). */
    public static Snapshot read(String bootstrap) {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(LabConfig.consumer(bootstrap, null))) {
            TopicPartition tp = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            long end = consumer.endOffsets(List.of(tp)).get(tp);
            long count = 0;
            Map<String, String> latest = new TreeMap<>();
            while (consumer.position(tp) < end) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    count++;
                    if (r.value() == null) {
                        latest.remove(r.key());           // tombstone: la clave deja de existir
                    } else {
                        latest.put(r.key(), r.value());
                    }
                }
            }
            return new Snapshot(count, latest);
        }
    }

    public static void writeUpdates(String bootstrap) throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(LabConfig.producer(bootstrap))) {
            for (int i = 1; i <= 50; i++) {
                for (String product : List.of("p-1", "p-2", "p-3")) {
                    producer.send(new ProducerRecord<>(TOPIC, product, "{\"precio\":" + (100 + i) + "}"));
                }
            }
            producer.send(new ProducerRecord<>(TOPIC, "p-3", null)).get();   // tombstone
        }
    }

    public static void run(String bootstrap, boolean waitForCompaction) throws Exception {
        title("Lab 08 · Compactación y tombstones en " + TOPIC);

        step("1. Escribir 150 cambios de precio (50 por producto) y borrar p-3 con un tombstone");
        writeUpdates(bootstrap);
        Snapshot before = read(bootstrap);
        info("Mensajes en el topic: %d", before.records());
        info("Estado reconstruido: %s", before.latest());

        if (!waitForCompaction) {
            lesson("Vuelve a lanzar con '08-compaction wait' para esperar a la compactación (~1-2 min).");
            return;
        }
        step("2. Esperar a que el segmento se cierre y actúe el 'log cleaner'");
        for (int i = 0; i < 6; i++) {
            sleep(15_000);
            // Un mensaje nuevo pasado segment.ms hace que el segmento anterior se cierre y sea compactable.
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(LabConfig.producer(bootstrap))) {
                producer.send(new ProducerRecord<>(TOPIC, "_tick", String.valueOf(System.currentTimeMillis()))).get();
            }
            Snapshot now = read(bootstrap);
            info("tras %3d s: %d mensajes en el topic", (i + 1) * 15, now.records());
        }
        Snapshot after = read(bootstrap);
        info("Estado reconstruido: %s", after.latest());
        lesson("Menos mensajes, MISMO estado: la compactación elimina valores antiguos, no el valor actual.");
        lesson("El tombstone de p-3 se conserva delete.retention.ms y después desaparece también.");
    }
}
