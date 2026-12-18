package com.example.labs.streams;

import com.example.labs.common.Events;
import com.example.labs.common.Json;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Streams 2 · Operaciones CON estado: count y reduce, KTable, state stores y repartición.
 *
 * <pre>
 * lab-orders (clave customerId)
 *   ├─ groupByKey ─ count ─────────────────────────▶ store "orders-per-customer" ─▶ lab-orders-per-customer
 *   └─ groupBy(productId) ─ [REPARTICIÓN] ─ reduce ─▶ store "revenue-per-product" ─▶ lab-revenue-per-product
 * </pre>
 *
 * El primer agregado usa la clave que ya trae el evento: no hay repartición.
 * El segundo cambia la clave a productId: Kafka Streams crea un topic interno "...-repartition",
 * escribe ahí todos los pedidos con la clave nueva y los vuelve a leer. Mira la topología impresa.
 * Guía: docs/08-kafka-streams-labs.md
 */
public final class StatefulTopology {

    public static final String PER_CUSTOMER = "lab-orders-per-customer";
    public static final String REVENUE = "lab-revenue-per-product";
    public static final String PER_CUSTOMER_STORE = "orders-per-customer";
    public static final String REVENUE_STORE = "revenue-per-product";

    private StatefulTopology() {
    }

    public static Topology build() {
        Serde<String> keys = Serdes.String();
        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, Events.Order> orders = builder.stream(Events.ORDERS, Consumed.with(keys, Serdes.String()))
                .mapValues(StatelessTopology::parse, Named.as("parse-json"))
                .filter((customer, order) -> order != null && order.quantity() > 0, Named.as("only-valid"));

        Serde<Events.Order> orderSerde = Json.serde(Events.Order.class);

        // 1. Pedidos por cliente: la clave ya es customerId -> groupByKey, sin repartición.
        orders.groupByKey(Grouped.with("by-customer", keys, orderSerde))
                .count(Named.as("count-orders"),
                        Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(PER_CUSTOMER_STORE)
                                .withKeySerde(keys).withValueSerde(Serdes.Long()))
                .toStream(Named.as("per-customer-changes"))
                .to(PER_CUSTOMER, Produced.with(keys, Serdes.Long()));

        // 2. Ingresos por producto: hay que agrupar por OTRA clave -> groupBy provoca repartición.
        orders.groupBy((customer, order) -> order.productId(), Grouped.with("by-product", keys, orderSerde))
                .aggregate(() -> 0.0,
                        (productId, order, revenue) -> revenue + order.total(),
                        Named.as("sum-revenue"),
                        Materialized.<String, Double, KeyValueStore<Bytes, byte[]>>as(REVENUE_STORE)
                                .withKeySerde(keys).withValueSerde(Serdes.Double()))
                .toStream(Named.as("revenue-changes"))
                .to(REVENUE, Produced.with(keys, Serdes.Double()));

        return builder.build();
    }
}
