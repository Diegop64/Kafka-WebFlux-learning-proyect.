package com.example.dashboard;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Panel web de todo el proyecto (http://localhost:8090).
 *
 * <p>Sirve una página estática (src/main/resources/static) y hace de GATEWAY: el navegador solo habla con
 * este servicio, y este reenvía las peticiones a order-service, inventory-service y analytics-service con
 * WebClient (incluidos los streams SSE). Además consulta Kafka directamente con la API Admin.
 * Así no hay problemas de CORS y practicas WebClient, que los otros servicios no usan.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class DashboardApplication {

    public static void main(String[] args) {
        SpringApplication.run(DashboardApplication.class, args);
    }
}
