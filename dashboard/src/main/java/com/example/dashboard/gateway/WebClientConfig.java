package com.example.dashboard.gateway;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;

import java.time.Duration;

/**
 * Dos WebClient con límites distintos. Se crean con WebClient.builder(): en Spring Boot 4 el
 * WebClient.Builder autoconfigurado vive en otro módulo (spring-boot-webclient) que este proyecto no usa.
 *
 * <p>Dos WebClient con límites distintos (teoría: módulo 04, apartado 4.2 de la guía):
 * <ul>
 *   <li><b>api</b>: peticiones normales. responseTimeout de 10 s: si un servicio no responde, no nos
 *       quedamos esperando para siempre ni acaparamos conexiones.</li>
 *   <li><b>streaming</b>: SSE. Aquí NO puede haber responseTimeout, porque una respuesta SSE dura minutos
 *       y entre evento y evento puede pasar mucho tiempo. Pool aparte para que los streams abiertos no
 *       agoten las conexiones de las peticiones normales.</li>
 * </ul>
 */
@Configuration
public class WebClientConfig {

    @Bean
    @Qualifier("api")
    public WebClient apiClient() {
        ConnectionProvider pool = ConnectionProvider.builder("dashboard-api")
                .maxConnections(100)
                .pendingAcquireMaxCount(500)
                .pendingAcquireTimeout(Duration.ofSeconds(5))
                .build();
        HttpClient http = HttpClient.create(pool).responseTimeout(Duration.ofSeconds(10));
        return WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(http))
                // El generador de carga puede devolver respuestas grandes: subimos el límite de 256 KB.
                .codecs(c -> c.defaultCodecs().maxInMemorySize(4 * 1024 * 1024))
                .build();
    }

    @Bean
    @Qualifier("streaming")
    public WebClient streamingClient() {
        ConnectionProvider pool = ConnectionProvider.builder("dashboard-sse").maxConnections(200).build();
        return WebClient.builder().clientConnector(new ReactorClientHttpConnector(HttpClient.create(pool))).build();
    }
}
