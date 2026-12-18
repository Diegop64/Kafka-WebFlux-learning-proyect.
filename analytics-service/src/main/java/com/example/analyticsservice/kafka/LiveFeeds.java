package com.example.analyticsservice.kafka;

import com.example.analyticsservice.model.LowStockAlert;
import com.example.analyticsservice.model.ProductSales;
import com.example.analyticsservice.streams.AnalyticsTopology;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.time.Duration;

/**
 * Puente Kafka → Reactor → SSE.
 *
 * <p>Lee los topics de SALIDA de la topología con un consumidor normal y reparte cada evento a todos
 * los clientes SSE conectados mediante un Sink caliente. Una sola lectura de Kafka para N navegadores.
 *
 * <p>El groupId lleva un UUID: cada instancia de la aplicación es su propio grupo y recibe TODOS los
 * eventos (si compartieran grupo, se repartirían las particiones y cada instancia vería solo una parte).
 * Con auto-offset-reset=latest, solo interesa lo nuevo.
 */
@Component
public class LiveFeeds {

    private final Sinks.Many<ProductSales> sales = Sinks.many().multicast().directBestEffort();
    private final Sinks.Many<LowStockAlert> alerts = Sinks.many().multicast().directBestEffort();

    @KafkaListener(topics = AnalyticsTopology.SALES_1M,
            groupId = "analytics-sse-sales-#{T(java.util.UUID).randomUUID()}",
            properties = {"auto.offset.reset=latest",
                    "spring.json.value.default.type=com.example.analyticsservice.model.ProductSales"})
    void onSales(ProductSales event) {
        sales.emitNext(event, Sinks.EmitFailureHandler.busyLooping(Duration.ofMillis(50)));
    }

    @KafkaListener(topics = AnalyticsTopology.LOW_STOCK,
            groupId = "analytics-sse-alerts-#{T(java.util.UUID).randomUUID()}",
            properties = {"auto.offset.reset=latest",
                    "spring.json.value.default.type=com.example.analyticsservice.model.LowStockAlert"})
    void onAlert(LowStockAlert event) {
        alerts.emitNext(event, Sinks.EmitFailureHandler.busyLooping(Duration.ofMillis(50)));
    }

    public Flux<ProductSales> sales() {
        return sales.asFlux();
    }

    public Flux<LowStockAlert> alerts() {
        return alerts.asFlux();
    }
}
