package com.example.dashboard.kafka;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.List;

/** Información de Kafka para el panel: topics, grupos con lag y visor de mensajes. */
@RestController
@RequestMapping("/api/kafka")
public class KafkaController {

    private final KafkaInfoService kafka;

    public KafkaController(KafkaInfoService kafka) {
        this.kafka = kafka;
    }

    @GetMapping("/topics")
    public Mono<ResponseEntity<List<KafkaInfoService.TopicInfo>>> topics() {
        return kafka.topics().map(ResponseEntity::ok).onErrorResume(e -> unavailable());
    }

    @GetMapping("/groups")
    public Mono<ResponseEntity<List<KafkaInfoService.GroupInfo>>> groups() {
        return kafka.groups().map(ResponseEntity::ok).onErrorResume(e -> unavailable());
    }

    @GetMapping("/topics/{topic}/messages")
    public Mono<ResponseEntity<List<KafkaInfoService.Message>>> messages(@PathVariable String topic,
                                                                       @RequestParam(defaultValue = "20") int limit,
                                                                       @RequestParam(defaultValue = "false") boolean committed) {
        return kafka.lastMessages(topic, Math.clamp(limit, 1, 200), committed).map(ResponseEntity::ok).onErrorResume(e -> unavailable());
    }

    private static <T> Mono<ResponseEntity<T>> unavailable() {
        return Mono.just(ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build());
    }
}
