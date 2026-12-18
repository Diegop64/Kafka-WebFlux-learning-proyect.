package com.example.labs;

import com.example.labs.clients.CompactionLab;
import com.example.labs.clients.ConsumerLab;
import com.example.labs.clients.DataGenerator;
import com.example.labs.clients.DeliverySemanticsLab;
import com.example.labs.clients.LagLab;
import com.example.labs.clients.ProducerLab;
import com.example.labs.clients.ProducerTuningLab;
import com.example.labs.clients.ReplayLab;
import com.example.labs.clients.TopicsLab;
import com.example.labs.clients.TransactionsLab;
import com.example.labs.common.LabConfig;
import com.example.labs.streams.StreamsLab;

import java.time.Duration;

/**
 * Punto de entrada de todos los laboratorios.
 *
 * <pre>
 * Desde kafka-labs (PowerShell):
 *   .\mvnw.cmd -q compile exec:java "-Dexec.args=01-topics"
 *   .\mvnw.cmd -q compile exec:java "-Dexec.args=04-consumer grupo-a consumidor-1"
 * O desde IntelliJ: ejecuta esta clase con los argumentos en la configuración de ejecución.
 * </pre>
 */
public final class Labs {

    private Labs() {
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = LabConfig.bootstrap();
        String lab = args.length == 0 ? "help" : args[0];
        String arg1 = args.length > 1 ? args[1] : null;
        String arg2 = args.length > 2 ? args[2] : null;

        switch (lab) {
            case "01-topics" -> TopicsLab.run(bootstrap);
            case "02-producer" -> ProducerLab.run(bootstrap);
            case "03-producer-tuning" -> ProducerTuningLab.run(bootstrap);
            case "04-consumer" -> ConsumerLab.run(bootstrap, or(arg1, "lab-group"), or(arg2, "consumidor-1"),
                    args.length > 3 && args[3].equals("kip848"));
            case "05-replay" -> ReplayLab.run(bootstrap, Integer.parseInt(or(arg1, "10")));
            case "06-delivery" -> DeliverySemanticsLab.run(bootstrap);
            case "07-transactions" -> TransactionsLab.run(bootstrap);
            case "08-compaction" -> CompactionLab.run(bootstrap, "wait".equals(arg1));
            case "09-lag" -> LagLab.run(bootstrap, or(arg1, "inventory-service"));
            case "10-generator" -> DataGenerator.run(bootstrap, Integer.parseInt(or(arg1, "5")),
                    Duration.ofSeconds(Long.parseLong(or(arg2, "600"))));
            case "11-streams" -> StreamsLab.run(bootstrap, or(arg1, "stateless"));
            default -> help(bootstrap);
        }
    }

    private static String or(String value, String fallback) {
        return value == null ? fallback : value;
    }

    private static void help(String bootstrap) {
        System.out.println("""
                Laboratorios de Kafka (broker: %s, cámbialo con KAFKA_BOOTSTRAP_SERVERS)

                  01-topics                         Crear y describir topics con la API Admin
                  02-producer                       Claves y particiones, síncrono y asíncrono, sin clave
                  03-producer-tuning                Lotes, compresión y acks: comparativa de rendimiento
                  04-consumer [grupo] [nombre] [kip848]  Consumidor con grupo, commit manual y rebalanceos
                  05-replay [minutos]               Releer desde el principio o desde hace N minutos
                  06-delivery                       Como mucho una vez frente a al menos una vez
                  07-transactions                   Transacciones, read_committed y exactly-once
                  08-compaction [wait]              Topics compactados y tombstones
                  09-lag [grupo]                    Lag de un grupo (por defecto inventory-service)
                  10-generator [pedidos/s] [segundos]  Datos para los labs de Streams
                  11-streams stateless|stateful|windows|joins  Ejecutar una topología de Kafka Streams

                Empieza por 01-topics: crea todos los topics que usan los demás laboratorios.
                """.formatted(bootstrap));
    }
}
