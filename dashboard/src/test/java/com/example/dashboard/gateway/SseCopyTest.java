package com.example.dashboard.gateway;

import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;

import static org.assertj.core.api.Assertions.assertThat;

/** analytics-service envía eventos SSE sin id: el relay no debe fallar (en Spring 7 builder.id(null) lanza NPE). */
class SseCopyTest {

    @Test
    void copiaEventosSinId() {
        var original = ServerSentEvent.<String>builder("{\"units\":3}").event("sales").build();
        var copia = GatewayController.copy(original);
        assertThat(copia.data()).isEqualTo("{\"units\":3}");
        assertThat(copia.event()).isEqualTo("sales");
        assertThat(copia.id()).isNull();
    }

    @Test
    void conservaElId() {
        var copia = GatewayController.copy(ServerSentEvent.<String>builder("x").id("sku-1").event("stock").build());
        assertThat(copia.id()).isEqualTo("sku-1");
    }
}
