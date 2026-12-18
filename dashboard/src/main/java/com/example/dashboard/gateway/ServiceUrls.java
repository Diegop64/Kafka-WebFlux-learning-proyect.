package com.example.dashboard.gateway;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Dónde están los servicios (application.properties, prefijo "dashboard"). */
@ConfigurationProperties("dashboard")
public record ServiceUrls(String orderUrl, String inventoryUrl, String analyticsUrl) {
}
