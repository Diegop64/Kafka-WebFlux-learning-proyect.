package com.example.orderservice.config;

import com.example.orderservice.kafka.OrderPublisher;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Spring (KafkaAdmin) crea este topic al arrancar si no existe. Si ya existe, no lo toca.
 *
 * <p>3 particiones = como mucho 3 consumidores trabajando en paralelo dentro de un mismo grupo.
 * 1 réplica porque en local hay un solo broker (en producción: 3 réplicas y min.insync.replicas=2).
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name(OrderPublisher.TOPIC)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
