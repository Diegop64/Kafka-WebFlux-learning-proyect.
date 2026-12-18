package com.example.labs.streams;

import com.example.labs.common.Events;
import com.example.labs.common.Json;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.SessionWindows;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;

import java.time.Duration;

/**
 * Streams 3 · Ventanas: tumbling con resultado final (suppress), hopping y session.
 *
 * <pre>
 * lab-orders ─ groupBy(productId) ─┬─ tumbling 1 min + gracia 30 s ─ sum ─ suppress ─▶ lab-revenue-1m-final
 *                                  └─ hopping 5 min, avanza 1 min ─ count ──────────▶ lab-orders-5m-hopping
 * lab-orders ─ groupByKey(customerId) ─ session (2 min de inactividad) ─ count ────▶ lab-customer-sessions
 * </pre>
 * Guía: docs/08-kafka-streams-labs.md
 */
public final class WindowedTopology {

    public static final String REVENUE_FINAL = "lab-revenue-1m-final";
    public static final String HOPPING = "lab-orders-5m-hopping";
    public static final String SESSIONS = "lab-customer-sessions";

    public static final Duration TUMBLING = Duration.ofMinutes(1);
    public static final Duration GRACE = Duration.ofSeconds(30);
    public static final Duration SESSION_GAP = Duration.ofMinutes(2);

    private WindowedTopology() {
    }

    public static Topology build() {
        Serde<String> keys = Serdes.String();
        Serde<Events.Order> orderSerde = Json.serde(Events.Order.class);
        Serde<StreamsModels.WindowResult> resultSerde = Json.serde(StreamsModels.WindowResult.class);

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, Events.Order> orders = builder.stream(Events.ORDERS, Consumed.with(keys, Serdes.String()))
                .mapValues(StatelessTopology::parse, Named.as("parse-json"))
                .filter((customer, order) -> order != null && order.quantity() > 0, Named.as("only-valid"));

        var byProduct = orders.groupBy((customer, order) -> order.productId(), Grouped.with("by-product", keys, orderSerde));

        // 1. Tumbling + suppress: UN solo resultado por ventana, cuando la ventana se cierra
        //    (fin de la ventana + periodo de gracia). Sin suppress saldría una actualización por pedido.
        byProduct.windowedBy(TimeWindows.ofSizeAndGrace(TUMBLING, GRACE))
                .aggregate(() -> 0.0, (productId, order, sum) -> sum + order.total(), Named.as("revenue-1m"),
                        org.apache.kafka.streams.kstream.Materialized.with(keys, Serdes.Double()))
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()).withName("only-final"))
                .toStream(Named.as("revenue-1m-stream"))
                .map((w, sum) -> KeyValue.pair(w.key(), new StreamsModels.WindowResult(
                        w.key(), w.window().startTime(), w.window().endTime(), sum)), Named.as("revenue-1m-result"))
                .to(REVENUE_FINAL, Produced.with(keys, resultSerde));

        // 2. Hopping: ventanas de 5 minutos que empiezan cada minuto (se solapan: un pedido cae en 5 ventanas).
        byProduct.windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)).advanceBy(Duration.ofMinutes(1)))
                .count(Named.as("count-5m"))
                .toStream(Named.as("count-5m-stream"))
                .map((w, count) -> KeyValue.pair(w.key(), new StreamsModels.WindowResult(
                        w.key(), w.window().startTime(), w.window().endTime(), count)), Named.as("count-5m-result"))
                .to(HOPPING, Produced.with(keys, resultSerde));

        // 3. Session: una "visita" del cliente dura mientras haga pedidos a menos de 2 minutos unos de otros.
        //    Cuando dos sesiones se fusionan, Streams emite null para la sesión antigua: hay que filtrarlo.
        orders.groupByKey(Grouped.with("by-customer", keys, orderSerde))
                .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(SESSION_GAP))
                .count(Named.as("count-session"))
                .toStream(Named.as("sessions-stream"))
                .filter((w, count) -> count != null, Named.as("skip-merged-sessions"))
                .map((w, count) -> KeyValue.pair(w.key(), new StreamsModels.WindowResult(
                        w.key(), w.window().startTime(), w.window().endTime(), count)), Named.as("session-result"))
                .to(SESSIONS, Produced.with(keys, resultSerde));

        return builder.build();
    }
}
