package com.example.labs.clients;

import com.example.labs.common.LabConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.lesson;
import static com.example.labs.common.Console.step;
import static com.example.labs.common.Console.title;

/**
 * Lab 03 · Ajustar el productor: acks, lotes (linger.ms, batch.size) y compresión.
 * Envía los mismos mensajes con tres configuraciones y compara rendimiento y métricas.
 * Guía: docs/02-productor.md
 */
public final class ProducerTuningLab {

    private static final String TOPIC = "lab-tuning";

    private ProducerTuningLab() {
    }

    public record Result(String name, long millis, double avgBatchBytes, double recordsPerRequest, double compressionRate) {
    }

    public static Result benchmark(String bootstrap, String name, Map<String, Object> overrides, int messages) throws Exception {
        Properties props = LabConfig.producer(bootstrap);
        props.putAll(overrides);
        String payload = "{\"evento\":\"lectura\",\"articulo\":\"a-123\",\"usuario\":\"u-456\",\"scroll\":80,\"relleno\":\""
                + "x".repeat(120) + "\"}";
        CountDownLatch done = new CountDownLatch(messages);
        long start = System.nanoTime();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < messages; i++) {
                producer.send(new ProducerRecord<>(TOPIC, "k-" + (i % 100), payload), (m, e) -> done.countDown());
            }
            done.await(120, TimeUnit.SECONDS);
            long millis = (System.nanoTime() - start) / 1_000_000;
            return new Result(name, millis,
                    metric(producer.metrics(), "batch-size-avg"),
                    metric(producer.metrics(), "records-per-request-avg"),
                    metric(producer.metrics(), "compression-rate-avg"));
        }
    }

    private static double metric(Map<MetricName, ? extends Metric> metrics, String name) {
        return metrics.entrySet().stream()
                .filter(e -> e.getKey().name().equals(name) && e.getKey().group().equals("producer-metrics"))
                .map(e -> e.getValue().metricValue())
                .filter(v -> v instanceof Number)
                .mapToDouble(v -> ((Number) v).doubleValue())
                .findFirst().orElse(Double.NaN);
    }

    public static void run(String bootstrap) throws Exception {
        title("Lab 03 · Ajuste del productor: lotes, compresión y acks");
        int messages = 50_000;
        info("Se envían %d mensajes de ~200 bytes con cada configuración al topic %s", messages, TOPIC);

        Result[] results = {
                benchmark(bootstrap, "sin lotes (linger=0, batch 16KB, sin compresión)", Map.of(
                        ProducerConfig.LINGER_MS_CONFIG, 0,
                        ProducerConfig.BATCH_SIZE_CONFIG, 16_384,
                        ProducerConfig.COMPRESSION_TYPE_CONFIG, "none"), messages),
                benchmark(bootstrap, "con lotes (linger=20, batch 128KB, zstd)", Map.of(
                        ProducerConfig.LINGER_MS_CONFIG, 20,
                        ProducerConfig.BATCH_SIZE_CONFIG, 131_072,
                        ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd"), messages),
                benchmark(bootstrap, "acks=1 sin idempotencia (más rápido, menos seguro)", Map.of(
                        ProducerConfig.ACKS_CONFIG, "1",
                        ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false,
                        ProducerConfig.LINGER_MS_CONFIG, 20,
                        ProducerConfig.BATCH_SIZE_CONFIG, 131_072,
                        ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd"), messages)
        };

        step("Resultados");
        for (Result r : results) {
            info("%-52s %6d ms  lote medio=%8.0f B  msgs/petición=%7.1f  compresión=%.2f",
                    r.name(), r.millis(), r.avgBatchBytes(), r.recordsPerRequest(), r.compressionRate());
        }
        lesson("Lotes más grandes = menos peticiones y mejor compresión: más rendimiento a cambio de algo de latencia.");
        lesson("compression-rate-avg = tamaño comprimido / original (0.20 = ocupa un 20 %).");
        lesson("En local, con un solo broker, acks=1 y acks=all cuestan casi lo mismo: con réplicas reales la diferencia crece.");
    }
}
