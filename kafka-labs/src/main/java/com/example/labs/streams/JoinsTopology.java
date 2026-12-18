package com.example.labs.streams;

import com.example.labs.common.Events;
import com.example.labs.common.Json;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;

import java.time.Duration;

/**
 * Streams 4 · Joins.
 *
 * <pre>
 * lab-products (KTable, clave productId)
 * lab-orders (clave customerId) ─ selectKey(productId) ─ [REPARTICIÓN] ─ join(products) ─▶ lab-orders-enriched
 *                               └ selectKey(orderId) ── [REPARTICIÓN] ─ join(payments, ventana 5 min) ─▶ lab-orders-paid
 * lab-payments (KStream, clave orderId)
 * </pre>
 *
 * Para unir, los dos lados deben tener la MISMA clave y estar co-particionados. lab-orders viene con clave
 * customerId, así que hay que cambiarla: Kafka Streams lo hace con un topic de repartición automático.
 * Guía: docs/08-kafka-streams-labs.md
 */
public final class JoinsTopology {

    public static final String ENRICHED = "lab-orders-enriched";
    public static final String PAID = "lab-orders-paid";
    public static final Duration PAYMENT_WINDOW = Duration.ofMinutes(5);

    private JoinsTopology() {
    }

    public static Topology build() {
        Serde<String> keys = Serdes.String();
        Serde<Events.Order> orderSerde = Json.serde(Events.Order.class);
        Serde<Events.Product> productSerde = Json.serde(Events.Product.class);
        Serde<Events.Payment> paymentSerde = Json.serde(Events.Payment.class);

        StreamsBuilder builder = new StreamsBuilder();

        KTable<String, Events.Product> products = builder.table(Events.PRODUCTS,
                Consumed.with(keys, productSerde), Materialized.as("products-store"));

        KStream<String, Events.Order> orders = builder.stream(Events.ORDERS, Consumed.with(keys, Serdes.String()))
                .mapValues(StatelessTopology::parse, Named.as("parse-json"))
                .filter((customer, order) -> order != null && order.quantity() > 0, Named.as("only-valid"));

        // 1. KStream-KTable: enriquecer cada pedido con el producto ACTUAL del catálogo.
        //    Inner join: si el producto no existe en la tabla, el pedido no sale.
        orders.selectKey((customer, order) -> order.productId(), Named.as("key-by-product"))
                .join(products,
                        (order, product) -> new StreamsModels.EnrichedOrder(order.id(), order.customerId(),
                                product.name(), product.category(), order.total()),
                        Joined.with(keys, orderSerde, productSerde).withName("orders-join-products"))
                .to(ENRICHED, Produced.with(keys, Json.serde(StreamsModels.EnrichedOrder.class)));

        // 2. KStream-KStream: emparejar cada pedido con su pago si llegan a menos de 5 minutos uno de otro.
        //    Ambos lados se guardan en stores de ventana mientras esperan a su pareja.
        KStream<String, Events.Payment> payments = builder.stream(Events.PAYMENTS, Consumed.with(keys, paymentSerde));
        orders.selectKey((customer, order) -> order.id(), Named.as("key-by-order"))
                .join(payments,
                        (order, payment) -> new StreamsModels.PaidOrder(order.id(), order.customerId(), order.total(),
                                order.createdAt(), payment.paidAt()),
                        JoinWindows.ofTimeDifferenceAndGrace(PAYMENT_WINDOW, Duration.ofMinutes(1)),
                        StreamJoined.with(keys, orderSerde, paymentSerde).withName("orders-join-payments"))
                .to(PAID, Produced.with(keys, Json.serde(StreamsModels.PaidOrder.class)));

        return builder.build();
    }
}
