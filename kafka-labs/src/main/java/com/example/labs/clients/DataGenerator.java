package com.example.labs.clients;

import com.example.labs.common.Events;
import com.example.labs.common.Json;
import com.example.labs.common.LabConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.sleep;
import static com.example.labs.common.Console.title;

/**
 * Lab 10 · Generador de datos para los laboratorios de Kafka Streams.
 * Publica el catálogo (lab-products), y después pedidos (lab-orders) y pagos (lab-payments) continuamente.
 * Un 80 % de los pedidos se paga entre 1 y 5 segundos después; el resto nunca (para ver el join "fallar").
 */
public final class DataGenerator {

    private DataGenerator() {
    }

    public static void run(String bootstrap, int ordersPerSecond, Duration duration) throws Exception {
        title("Lab 10 · Generador: " + ordersPerSecond + " pedidos/s durante " + duration.toSeconds() + " s");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(LabConfig.producer(bootstrap))) {
            for (Events.Product p : Events.CATALOG) {
                producer.send(new ProducerRecord<>(Events.PRODUCTS, p.id(), Json.write(p))).get();
            }
            info("Catálogo publicado en %s (%d productos)", Events.PRODUCTS, Events.CATALOG.size());

            Instant end = Instant.now().plus(duration);
            long sent = 0;
            while (Instant.now().isBefore(end)) {
                for (int i = 0; i < ordersPerSecond; i++) {
                    Events.Order order = Events.randomOrder();
                    producer.send(new ProducerRecord<>(Events.ORDERS, order.customerId(), Json.write(order)));
                    if (ThreadLocalRandom.current().nextDouble() < 0.8) {
                        long delay = 1_000 + ThreadLocalRandom.current().nextLong(4_000);
                        Events.Payment payment = new Events.Payment(order.id(), order.total(),
                                order.createdAt().plusMillis(delay));
                        // El timestamp del registro = cuándo "ocurrió" el pago: es el que usan las ventanas y joins.
                        producer.send(new ProducerRecord<>(Events.PAYMENTS, null, payment.paidAt().toEpochMilli(),
                                order.id(), Json.write(payment)));
                    }
                    sent++;
                }
                sleep(1_000);
                if (sent % (ordersPerSecond * 10L) == 0) {
                    info("%d pedidos enviados", sent);
                }
            }
            info("Fin: %d pedidos", sent);
        }
    }
}
