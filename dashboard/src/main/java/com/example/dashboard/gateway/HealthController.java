package com.example.dashboard.gateway;

import com.example.dashboard.kafka.KafkaInfoService;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Estado de cada pieza, comprobado EN PARALELO con Mono.zip: el tiempo total es el de la más lenta,
 * no la suma (guía, módulo 01: concurrencia frente a paralelismo).
 */
@RestController
public class HealthController {

    public record Status(boolean up, long millis, String detail) {
    }

    private final WebClient api;
    private final ServiceUrls urls;
    private final KafkaInfoService kafka;

    public HealthController(@Qualifier("api") WebClient api, ServiceUrls urls, KafkaInfoService kafka) {
        this.api = api;
        this.urls = urls;
        this.kafka = kafka;
    }

    @GetMapping("/gw/health")
    public Mono<Map<String, Status>> health() {
        return Mono.zip(
                ping(urls.orderUrl() + "/api/orders"),          // GET no existe: un 405 también significa "está vivo"
                ping(urls.inventoryUrl() + "/api/inventory"),
                ping(urls.analyticsUrl() + "/api/analytics/topology"),
                kafkaStatus()
        ).map(t -> {
            Map<String, Status> result = new LinkedHashMap<>();
            result.put("order-service", t.getT1());
            result.put("inventory-service", t.getT2());
            result.put("analytics-service", t.getT3());
            result.put("kafka", t.getT4());
            return result;
        });
    }

    /** Cualquier respuesta HTTP = el servicio está arrancado. Solo un error de conexión o timeout = caído. */
    private Mono<Status> ping(String url) {
        return Mono.defer(() -> {
            long start = System.nanoTime();
            return api.get().uri(url)
                    .exchangeToMono(response -> Mono.just(response.statusCode().value()))
                    .timeout(Duration.ofSeconds(2))
                    .map(code -> new Status(true, (System.nanoTime() - start) / 1_000_000, "HTTP " + code))
                    .onErrorResume(e -> Mono.just(new Status(false, (System.nanoTime() - start) / 1_000_000,
                            "no responde")));
        });
    }

    private Mono<Status> kafkaStatus() {
        return Mono.defer(() -> {
            long start = System.nanoTime();
            return kafka.brokerCount()
                    .map(n -> new Status(true, (System.nanoTime() - start) / 1_000_000, n + " broker(s)"))
                    .timeout(Duration.ofSeconds(4))
                    .onErrorResume(e -> Mono.just(new Status(false, (System.nanoTime() - start) / 1_000_000,
                            "no responde")));
        });
    }
}
