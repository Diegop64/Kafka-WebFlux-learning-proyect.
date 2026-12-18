package com.example.dashboard.gateway;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Set;

/**
 * Gateway reactivo: reenvía las peticiones del panel a los servicios.
 *
 * <p>Conceptos que practica (guía: módulos 03 y 04):
 * <ul>
 *   <li>WebClient con {@code exchangeToMono}: se reenvía el código HTTP y el cuerpo tal cual, también los errores.</li>
 *   <li>{@code timeout} + {@code onErrorResume}: si un servicio está parado, el panel recibe un 503 claro
 *       en lugar de quedarse colgado.</li>
 *   <li>Reenvío de SSE con {@code bodyToFlux(ServerSentEvent)} y {@code publish(...)} para compartir una sola
 *       conexión entre los datos y la señal de fin del latido.</li>
 * </ul>
 */
@RestController
@RequestMapping("/gw")
public class GatewayController {

    private static final Set<String> LABS = Set.of("poison", "invalid", "flaky", "duplicate");
    private static final ParameterizedTypeReference<ServerSentEvent<String>> SSE_TYPE = new ParameterizedTypeReference<>() {
    };

    private final WebClient api;
    private final WebClient streaming;
    private final ServiceUrls urls;

    public GatewayController(@Qualifier("api") WebClient api, @Qualifier("streaming") WebClient streaming, ServiceUrls urls) {
        this.api = api;
        this.streaming = streaming;
        this.urls = urls;
    }

    // ───────────── order-service ─────────────

    @PostMapping(value = "/orders", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<String>> createOrder(@RequestBody String json) {
        return forward("order-service", api.post().uri(urls.orderUrl() + "/api/orders")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(json), Duration.ofSeconds(15));
    }

    /** El generador de carga puede tardar: le damos hasta 2 minutos. */
    @PostMapping("/orders/random")
    public Mono<ResponseEntity<String>> random(ServerHttpRequest request) {
        String query = request.getURI().getRawQuery();
        return forward("order-service", api.post()
                .uri(urls.orderUrl() + "/api/orders/random" + (query == null ? "" : "?" + query)), Duration.ofMinutes(2));
    }

    /** Endpoints de laboratorio: poison, invalid, flaky y duplicate. */
    @PostMapping("/orders/lab/{kind}")
    public Mono<ResponseEntity<String>> lab(@PathVariable String kind) {
        if (!LABS.contains(kind)) {
            return Mono.just(ResponseEntity.badRequest().body("{\"error\":\"laboratorio desconocido\"}"));
        }
        return forward("order-service", api.post().uri(urls.orderUrl() + "/api/orders/" + kind), Duration.ofSeconds(15));
    }

    // ───────────── inventory-service ─────────────

    @GetMapping("/inventory")
    public Mono<ResponseEntity<String>> inventory() {
        return forward("inventory-service", api.get().uri(urls.inventoryUrl() + "/api/inventory"), Duration.ofSeconds(10));
    }

    @GetMapping("/dlt")
    public Mono<ResponseEntity<String>> dlt() {
        return forward("inventory-service", api.get().uri(urls.inventoryUrl() + "/api/dlt"), Duration.ofSeconds(10));
    }

    @GetMapping(value = "/inventory/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> inventoryStream() {
        return relay("inventory-service", urls.inventoryUrl() + "/api/inventory/stream");
    }

    // ───────────── analytics-service ─────────────

    @GetMapping("/analytics/units-sold")
    public Mono<ResponseEntity<String>> unitsSold() {
        return forward("analytics-service", api.get().uri(urls.analyticsUrl() + "/api/analytics/units-sold"), Duration.ofSeconds(15));
    }

    @GetMapping("/analytics/sales/{productId}")
    public Mono<ResponseEntity<String>> sales(@PathVariable String productId, ServerHttpRequest request) {
        String query = request.getURI().getRawQuery();
        return forward("analytics-service", api.get().uri(urls.analyticsUrl() + "/api/analytics/sales/{id}"
                + (query == null ? "" : "?" + query), productId), Duration.ofSeconds(15));
    }

    @GetMapping("/analytics/topology")
    public Mono<ResponseEntity<String>> topology() {
        return forward("analytics-service", api.get().uri(urls.analyticsUrl() + "/api/analytics/topology"), Duration.ofSeconds(10));
    }

    @GetMapping(value = "/analytics/sales/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> salesStream() {
        return relay("analytics-service", urls.analyticsUrl() + "/api/analytics/sales/stream");
    }

    @GetMapping(value = "/analytics/alerts/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> alertsStream() {
        return relay("analytics-service", urls.analyticsUrl() + "/api/analytics/alerts/stream");
    }

    // ───────────── piezas comunes ─────────────

    /**
     * Ejecuta la petición y devuelve la respuesta del servicio tal cual (código, tipo y cuerpo).
     * Si el servicio no contesta (parado, timeout), responde 503 con un JSON que el panel muestra.
     */
    private Mono<ResponseEntity<String>> forward(String service, WebClient.RequestHeadersSpec<?> spec, Duration timeout) {
        return spec.exchangeToMono(response -> response.bodyToMono(String.class)
                        .defaultIfEmpty("")
                        .map(body -> ResponseEntity.status(response.statusCode())
                                .contentType(response.headers().contentType().orElse(MediaType.APPLICATION_JSON))
                                .body(body)))
                .timeout(timeout)
                .onErrorResume(e -> Mono.just(ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body("{\"service\":\"%s\",\"error\":\"%s\"}".formatted(service, describe(e)))));
    }

    /**
     * Reenvía un stream SSE de un servicio al navegador.
     *
     * <p>Los latidos del servicio de origen (comentarios sin datos) se descartan y el gateway añade los suyos.
     * {@code publish(shared -> ...)} comparte UNA suscripción al origen entre dos usos: los datos y
     * {@code shared.then()}, que avisa al latido de que el origen ha terminado. Sin publish, cada uso abriría
     * su propia conexión HTTP (el Flux es frío).
     *
     * <p>Si el servicio cae, se envía un evento "gateway-error" y el stream termina; el EventSource del
     * navegador reconecta solo a los pocos segundos.
     */
    private Flux<ServerSentEvent<String>> relay(String service, String url) {
        Flux<ServerSentEvent<String>> upstream = streaming.get().uri(url)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .retrieve()
                .bodyToFlux(SSE_TYPE)
                .filter(event -> event.data() != null)
                .map(GatewayController::copy)
                .onErrorResume(e -> Flux.just(ServerSentEvent
                        .builder("{\"service\":\"%s\",\"error\":\"%s\"}".formatted(service, describe(e)))
                        .event("gateway-error").build()));

        return upstream.publish(shared -> Flux.merge(
                shared,
                Flux.interval(Duration.ofSeconds(15))
                        .map(i -> ServerSentEvent.<String>builder().comment("keepalive").build())
                        .takeUntilOther(shared.then())));
    }

    /** Copia data, event e id. Ojo: en Spring 7 builder.id(null) / event(null) lanza NullPointerException. */
    static ServerSentEvent<String> copy(ServerSentEvent<String> event) {
        ServerSentEvent.Builder<String> builder = ServerSentEvent.builder(event.data());
        if (event.event() != null) builder.event(event.event());
        if (event.id() != null) builder.id(event.id());
        return builder.build();
    }

    private static String describe(Throwable e) {
        String text = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
        return text.replace("\\", "/").replace("\"", "'");
    }
}
