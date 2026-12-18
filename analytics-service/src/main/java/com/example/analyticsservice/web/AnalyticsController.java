package com.example.analyticsservice.web;

import com.example.analyticsservice.kafka.LiveFeeds;
import com.example.analyticsservice.model.InventoryItem;
import com.example.analyticsservice.model.LowStockAlert;
import com.example.analyticsservice.model.ProductSales;
import com.example.analyticsservice.model.SalesWindow;
import com.example.analyticsservice.model.UnitsSold;
import com.example.analyticsservice.streams.AnalyticsTopology;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.kafka.streams.KafkaStreamsInteractiveQueryService;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Consultas interactivas (interactive queries): la API lee directamente los state stores locales de
 * Kafka Streams, sin otra base de datos.
 *
 * <p>Leer un store es una operación síncrona (memoria o RocksDB en disco) y, si Kafka Streams aún está
 * arrancando o rebalanceando, Spring reintenta durante unos segundos. Por eso cada consulta va en
 * {@code Schedulers.boundedElastic()}: nunca bloqueamos el event loop de Netty.
 *
 * <p>Con varias instancias, cada una solo tiene SUS particiones: habría que averiguar qué instancia tiene
 * cada clave (getKafkaStreamsApplicationHostInfo) y reenviar la petición. Aquí hay una sola instancia.
 */
@RestController
@RequestMapping("/api/analytics")
@RequiredArgsConstructor
public class AnalyticsController {

    private final KafkaStreamsInteractiveQueryService queries;
    private final StreamsBuilderFactoryBean streams;
    private final LiveFeeds feeds;

    /** Ranking de productos por unidades vendidas (store "units-sold-store"). */
    @GetMapping("/units-sold")
    public Mono<List<UnitsSold>> unitsSold() {
        return blocking(() -> {
            ReadOnlyKeyValueStore<String, Long> store = queries.retrieveQueryableStore(
                    AnalyticsTopology.UNITS_STORE, QueryableStoreTypes.keyValueStore());
            List<UnitsSold> result = new ArrayList<>();
            try (KeyValueIterator<String, Long> it = store.all()) {   // los iteradores hay que cerrarlos
                it.forEachRemaining(kv -> result.add(new UnitsSold(kv.key, kv.value)));
            }
            result.sort(Comparator.comparingLong(UnitsSold::units).reversed());
            return result;
        });
    }

    @GetMapping("/units-sold/{productId}")
    public Mono<ResponseEntity<UnitsSold>> unitsSold(@PathVariable String productId) {
        return blocking(() -> {
            ReadOnlyKeyValueStore<String, Long> store = queries.retrieveQueryableStore(
                    AnalyticsTopology.UNITS_STORE, QueryableStoreTypes.keyValueStore());
            Long units = store.get(productId);
            return units == null ? ResponseEntity.<UnitsSold>notFound().build()
                    : ResponseEntity.ok(new UnitsSold(productId, units));
        });
    }

    /** Ventas por minuto de un producto en los últimos N minutos (store de ventanas). */
    @GetMapping("/sales/{productId}")
    public Mono<List<ProductSales>> sales(@PathVariable String productId,
                                          @RequestParam(defaultValue = "15") int minutes) {
        return blocking(() -> {
            ReadOnlyWindowStore<String, SalesWindow> store = queries.retrieveQueryableStore(
                    AnalyticsTopology.SALES_STORE, QueryableStoreTypes.windowStore());
            Instant to = Instant.now();
            Instant from = to.minus(Duration.ofMinutes(Math.clamp(minutes, 1, 24 * 60)));
            List<ProductSales> result = new ArrayList<>();
            try (WindowStoreIterator<SalesWindow> it = store.fetch(productId, from, to)) {
                while (it.hasNext()) {
                    KeyValue<Long, SalesWindow> kv = it.next();   // clave = inicio de la ventana (epoch ms)
                    Instant start = Instant.ofEpochMilli(kv.key);
                    result.add(new ProductSales(productId, start, start.plus(AnalyticsTopology.WINDOW),
                            kv.value.orders(), kv.value.units()));
                }
            }
            return result;
        });
    }

    /** Stock actual según la KTable construida desde el topic compactado. */
    @GetMapping("/stock/{productId}")
    public Mono<ResponseEntity<InventoryItem>> stock(@PathVariable String productId) {
        return blocking(() -> {
            ReadOnlyKeyValueStore<String, InventoryItem> store = queries.retrieveQueryableStore(
                    AnalyticsTopology.INVENTORY_STORE, QueryableStoreTypes.keyValueStore());
            InventoryItem item = store.get(productId);
            return item == null ? ResponseEntity.<InventoryItem>notFound().build() : ResponseEntity.ok(item);
        });
    }

    /** La topología tal como la ve Kafka Streams: sub-topologías, procesadores, stores y topics. */
    @GetMapping(value = "/topology", produces = MediaType.TEXT_PLAIN_VALUE)
    public Mono<String> topology() {
        return Mono.fromSupplier(() -> streams.getTopology() == null ? "La topología aún no está construida"
                : streams.getTopology().describe().toString());
    }

    @GetMapping(value = "/sales/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<ProductSales>> salesStream() {
        return withHeartbeat(feeds.sales()
                .onBackpressureLatest()
                .map(s -> ServerSentEvent.builder(s).event("sales").build()));
    }

    @GetMapping(value = "/alerts/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<LowStockAlert>> alertsStream() {
        return withHeartbeat(feeds.alerts().map(a -> ServerSentEvent.builder(a).event("low-stock").build()));
    }

    @ExceptionHandler(InvalidStateStoreException.class)
    public ResponseEntity<String> notReady(InvalidStateStoreException e) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body("Kafka Streams aún no está listo (arrancando o rebalanceando). Prueba en unos segundos.");
    }

    private static <T> Mono<T> blocking(java.util.concurrent.Callable<T> query) {
        return Mono.fromCallable(query).subscribeOn(Schedulers.boundedElastic());
    }

    private static <T> Flux<ServerSentEvent<T>> withHeartbeat(Flux<ServerSentEvent<T>> data) {
        Flux<ServerSentEvent<T>> heartbeat = Flux.interval(Duration.ofSeconds(15))
                .map(i -> ServerSentEvent.<T>builder().comment("keepalive").build());
        return Flux.merge(data, heartbeat);
    }
}
