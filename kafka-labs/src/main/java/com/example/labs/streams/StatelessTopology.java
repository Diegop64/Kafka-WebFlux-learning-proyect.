package com.example.labs.streams;

import com.example.labs.common.Events;
import com.example.labs.common.Json;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;

/**
 * Streams 1 · Operaciones SIN estado: filter, mapValues, split (ramas).
 * Cada evento se procesa solo, sin recordar nada de los anteriores. No hay state stores.
 *
 * <pre>
 * lab-orders ─ filter(válido) ─ mapValues(OrderLine) ─ split ─┬─ total >= 100 ─▶ lab-orders-big
 *                                                             └─ resto ─────────▶ lab-orders-normal
 * </pre>
 * Guía: docs/08-kafka-streams-labs.md
 */
public final class StatelessTopology {

    public static final String BIG = "lab-orders-big";
    public static final String NORMAL = "lab-orders-normal";

    private StatelessTopology() {
    }

    public static Topology build() {
        Serde<String> keys = Serdes.String();
        Serde<Events.Order> orderSerde = Json.serde(Events.Order.class);
        Serde<StreamsModels.OrderLine> lineSerde = Json.serde(StreamsModels.OrderLine.class);

        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(Events.ORDERS, Consumed.with(keys, Serdes.String()))
                // En lab-orders conviven JSON y texto de otros labs: convertimos con cuidado y filtramos lo que no sirve.
                .mapValues(StatelessTopology::parse, Named.as("parse-json"))
                .filter((customer, order) -> order != null && order.quantity() > 0, Named.as("only-valid"))
                // mapValues NO cambia la clave: no habrá repartición aguas abajo. Úsalo siempre que puedas.
                .mapValues(o -> new StreamsModels.OrderLine(o.id(), o.customerId(), o.productId(), o.total()),
                        Named.as("to-order-line"))
                .split(Named.as("by-size-"))
                .branch((customer, line) -> line.total() >= 100,
                        Branched.withConsumer(big -> big.to(BIG, Produced.with(keys, lineSerde)), "big"))
                .defaultBranch(Branched.withConsumer(normal -> normal.to(NORMAL, Produced.with(keys, lineSerde)), "normal"));
        return builder.build();
    }

    static Events.Order parse(String value) {
        try {
            return Json.read(value, Events.Order.class);
        } catch (RuntimeException e) {
            return null;
        }
    }
}
