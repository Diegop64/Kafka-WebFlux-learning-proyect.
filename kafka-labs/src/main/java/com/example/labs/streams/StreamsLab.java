package com.example.labs.streams;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;

import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.lesson;
import static com.example.labs.common.Console.title;

/**
 * Lab 11 · Ejecuta una de las topologías contra el broker real.
 * Antes, arranca el generador (lab 10) en otra terminal para que haya datos.
 * Mira los topics de salida en Kafbat UI (http://localhost:8080).
 */
public final class StreamsLab {

    private StreamsLab() {
    }

    public static Topology topology(String name) {
        return switch (name) {
            case "stateless" -> StatelessTopology.build();
            case "stateful" -> StatefulTopology.build();
            case "windows" -> WindowedTopology.build();
            case "joins" -> JoinsTopology.build();
            default -> throw new IllegalArgumentException("Topologías: stateless, stateful, windows, joins");
        };
    }

    public static void run(String bootstrap, String name) throws InterruptedException {
        Topology topology = topology(name);
        title("Lab 11 · Kafka Streams: topología '" + name + "'");
        System.out.println(topology.describe());
        lesson("Fíjate en las sub-topologías, los topics '-repartition' y los stores (con su '-changelog').");

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "lab-streams-" + name);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(StreamsConfig.STATE_DIR_CONFIG,
                Path.of(System.getProperty("java.io.tmpdir"), "kafka-streams-labs").toString());
        // Confirmar cada segundo para ver los resultados enseguida (por defecto son 30 s con at_least_once).
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1_000);

        KafkaStreams streams = new KafkaStreams(topology, props);
        streams.setStateListener((now, before) -> info("Estado: %s -> %s", before, now));
        CountDownLatch stop = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            stop.countDown();
        }));
        streams.start();
        info("En marcha. Ctrl+C para parar.");
        stop.await();
    }
}
