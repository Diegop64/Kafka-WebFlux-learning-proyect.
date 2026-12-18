package com.example.labs.clients;

import com.example.labs.common.Events;
import com.example.labs.common.Json;
import com.example.labs.common.LabConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.lesson;
import static com.example.labs.common.Console.step;
import static com.example.labs.common.Console.title;

/**
 * Lab 02 · El productor: claves y particiones, envío síncrono y asíncrono, cabeceras.
 * Guía: docs/02-productor.md
 */
public final class ProducerLab {

    private ProducerLab() {
    }

    /** Envía pedidos con clave = cliente y devuelve en qué partición acabó cada cliente. */
    public static Map<String, List<Integer>> sendKeyed(String bootstrap, int ordersPerCustomer) throws Exception {
        Map<String, List<Integer>> partitionsByCustomer = new TreeMap<>();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(LabConfig.producer(bootstrap))) {
            for (int i = 0; i < ordersPerCustomer; i++) {
                for (String customer : Events.CUSTOMERS) {
                    Events.Order order = Events.randomOrder();
                    order = new Events.Order(order.id(), customer, order.productId(), order.quantity(),
                            order.unitPrice(), order.createdAt());
                    ProducerRecord<String, String> record = new ProducerRecord<>(Events.ORDERS, customer, Json.write(order));
                    record.headers().add("eventType", "OrderCreated".getBytes(StandardCharsets.UTF_8));
                    // Envío SÍNCRONO: get() bloquea hasta que el broker confirma. Sencillo, pero lento:
                    // un mensaje en vuelo cada vez. Útil para aprender, no para producción.
                    RecordMetadata meta = producer.send(record).get(10, TimeUnit.SECONDS);
                    partitionsByCustomer.computeIfAbsent(customer, c -> new ArrayList<>()).add(meta.partition());
                }
            }
        }
        return partitionsByCustomer;
    }

    public static void run(String bootstrap) throws Exception {
        title("Lab 02 · Productor: claves, particiones, síncrono y asíncrono");

        step("1. Envío síncrono con clave = cliente (3 pedidos por cliente)");
        sendKeyed(bootstrap, 3).forEach((customer, partitions) ->
                info("%-8s -> particiones %s", customer, partitions));
        lesson("Misma clave => misma partición SIEMPRE (hash de la clave % número de particiones).");
        lesson("Por eso los pedidos de un cliente quedan en orden entre sí. Entre clientes distintos no hay orden.");

        step("2. Envío asíncrono con callback: muchos mensajes en vuelo a la vez");
        int total = 1_000;
        CountDownLatch done = new CountDownLatch(total);
        long start = System.nanoTime();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(LabConfig.producer(bootstrap))) {
            for (int i = 0; i < total; i++) {
                Events.Order order = Events.randomOrder();
                producer.send(new ProducerRecord<>(Events.ORDERS, order.customerId(), Json.write(order)),
                        (metadata, exception) -> {
                            // El callback se ejecuta en el hilo de E/S del productor: tiene que ser rápido.
                            if (exception != null) {
                                System.err.println("Error: " + exception);
                            }
                            done.countDown();
                        });
            }
            done.await(30, TimeUnit.SECONDS);
        }
        info("%d mensajes confirmados en %d ms", total, (System.nanoTime() - start) / 1_000_000);
        lesson("send() solo deja el mensaje en un buffer; un hilo interno lo agrupa en lotes y lo envía.");

        step("3. Sin clave: el 'sticky partitioner' llena un lote en una partición y luego cambia");
        Map<Integer, Integer> perPartition = new TreeMap<>();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(LabConfig.producer(bootstrap))) {
            for (int i = 0; i < 300; i++) {
                RecordMetadata meta = producer.send(new ProducerRecord<>(Events.ORDERS, null, "sin-clave-" + i)).get();
                perPartition.merge(meta.partition(), 1, Integer::sum);
            }
        }
        info("Reparto de 300 mensajes sin clave: %s", perPartition);
        lesson("Sin clave hay buen reparto de carga, pero ninguna garantía de orden entre mensajes.");
    }
}
