package com.example.orderservice.web;

import com.example.orderservice.kafka.OrderPublisher;
import com.example.orderservice.model.LoadResult;
import com.example.orderservice.model.Order;
import com.example.orderservice.model.OrderAccepted;
import com.example.orderservice.model.OrderRequest;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * API de pedidos. Además del endpoint normal, incluye endpoints "de laboratorio"
 * para provocar a propósito las situaciones que se estudian en docs/.
 */
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderPublisher publisher;

    /** Crea un pedido. {@code @Valid} aplica las reglas de OrderRequest; si fallan, responde 400. */
    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Mono<OrderAccepted> create(@Valid @RequestBody Mono<OrderRequest> request) {
        return request
                .map(r -> Order.of(r.productId(), r.quantity()))
                .flatMap(publisher::publish);
    }

    /**
     * Generador de carga. Envía {@code count} pedidos aleatorios repartidos entre {@code products}
     * productos, con como mucho {@code concurrency} envíos en vuelo a la vez (segundo parámetro de flatMap).
     * Úsalo para ver el reparto por particiones, el lag del consumidor y el efecto del batching.
     */
    @PostMapping("/random")
    public Mono<LoadResult> random(@RequestParam(defaultValue = "100") int count,
                                   @RequestParam(defaultValue = "5") int products,
                                   @RequestParam(defaultValue = "16") int concurrency) {
        int safeCount = Math.clamp(count, 1, 200_000);
        int safeProducts = Math.clamp(products, 1, 1_000);
        int safeConcurrency = Math.clamp(concurrency, 1, 512);
        return Mono.defer(() -> {
            long start = System.nanoTime();
            return Flux.range(0, safeCount)
                    .map(i -> Order.of("sku-" + ThreadLocalRandom.current().nextInt(safeProducts),
                            1 + ThreadLocalRandom.current().nextInt(5)))
                    .flatMap(publisher::publish, safeConcurrency)
                    .collect(LoadResult.Stats::new, LoadResult.Stats::add)
                    .map(stats -> stats.finish((System.nanoTime() - start) / 1_000_000));
        });
    }

    /** Laboratorio DLT (1): envía un mensaje que no es JSON. El consumidor no puede ni leerlo. */
    @PostMapping("/poison")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Mono<Void> poison() {
        return publisher.publishRaw("sku-poison", "{esto no es JSON válido");
    }

    /**
     * Laboratorio DLT (2): pedido con cantidad negativa, saltándose la validación de la API.
     * El consumidor lo lee bien, pero la regla de negocio lo rechaza: error NO reintentable, va directo a la DLT.
     */
    @PostMapping("/invalid")
    @ResponseStatus(HttpStatus.CREATED)
    public Mono<OrderAccepted> invalid() {
        return publisher.publish(new Order(UUID.randomUUID().toString(), "sku-invalid", -5, Instant.now()));
    }

    /**
     * Laboratorio de reintentos: el producto "sku-flaky" falla en el consumidor las dos primeras veces
     * (simula una base de datos caída un momento). Verás los reintentos con espera creciente y luego el éxito.
     */
    @PostMapping("/flaky")
    @ResponseStatus(HttpStatus.CREATED)
    public Mono<OrderAccepted> flaky() {
        return publisher.publish(Order.of("sku-flaky", 1));
    }

    /**
     * Laboratorio de idempotencia: publica el MISMO pedido (mismo id) dos veces, como pasaría con un
     * reintento del productor o un reprocesado. El consumidor idempotente solo debe descontar stock una vez.
     */
    @PostMapping("/duplicate")
    @ResponseStatus(HttpStatus.CREATED)
    public Flux<OrderAccepted> duplicate() {
        Order order = Order.of("sku-dup", 1);
        return Flux.fromIterable(List.of(order, order)).concatMap(publisher::publish);
    }
}
