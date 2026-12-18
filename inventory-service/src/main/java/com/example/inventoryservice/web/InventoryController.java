package com.example.inventoryservice.web;

import com.example.inventoryservice.kafka.DeadLetterListener;
import com.example.inventoryservice.model.DeadLetter;
import com.example.inventoryservice.model.InventoryItem;
import com.example.inventoryservice.service.InventoryService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class InventoryController {

    private final InventoryService inventoryService;
    private final DeadLetterListener deadLetters;

    @GetMapping("/inventory")
    public Flux<InventoryItem> inventory() {
        return Flux.defer(() -> Flux.fromIterable(inventoryService.snapshot()));
    }

    @GetMapping("/inventory/{productId}")
    public Mono<ResponseEntity<InventoryItem>> item(@PathVariable String productId) {
        return Mono.fromSupplier(() -> inventoryService.find(productId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build()));
    }

    /**
     * Server-Sent Events: primero la foto actual y después cada cambio en vivo.
     * Se le añade un latido cada 15 s (un comentario SSE) para que proxies y navegadores no cierren
     * la conexión por inactividad.
     */
    @GetMapping(value = "/inventory/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<InventoryItem>> stream() {
        Flux<ServerSentEvent<InventoryItem>> data = Flux.concat(
                        Flux.defer(() -> Flux.fromIterable(inventoryService.snapshot())),
                        inventoryService.liveUpdates())
                .map(item -> ServerSentEvent.builder(item).event("stock").id(item.productId()).build());
        Flux<ServerSentEvent<InventoryItem>> heartbeat = Flux.interval(Duration.ofSeconds(15))
                .map(i -> ServerSentEvent.<InventoryItem>builder().comment("keepalive").build());
        return Flux.merge(data, heartbeat);
    }

    /** Los últimos mensajes que acabaron en la DLT y por qué. */
    @GetMapping("/dlt")
    public Flux<DeadLetter> deadLetters() {
        return Flux.defer(() -> Flux.fromIterable(deadLetters.recent()));
    }
}
