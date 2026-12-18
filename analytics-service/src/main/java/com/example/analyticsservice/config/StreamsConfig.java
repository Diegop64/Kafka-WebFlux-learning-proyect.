package com.example.analyticsservice.config;

import com.example.analyticsservice.model.Order;
import com.example.analyticsservice.streams.AnalyticsTopology;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.streams.KafkaStreamsInteractiveQueryService;

/**
 * Integra Kafka Streams con Spring.
 *
 * <p>{@code @EnableKafkaStreams} + {@code spring.kafka.streams.application-id} hacen que Spring Boot cree un
 * StreamsBuilderFactoryBean: un StreamsBuilder que arranca y para el KafkaStreams junto con la aplicación.
 */
@Configuration
@EnableKafkaStreams
public class StreamsConfig {

    @Bean
    public KStream<String, Order> analyticsTopology(StreamsBuilder builder) {
        return AnalyticsTopology.build(builder);
    }

    /** Servicio de Spring para consultar los state stores locales (interactive queries). */
    @Bean
    public KafkaStreamsInteractiveQueryService interactiveQueryService(StreamsBuilderFactoryBean factoryBean) {
        return new KafkaStreamsInteractiveQueryService(factoryBean);
    }

    // Kafka Streams exige que los topics de entrada existan al arrancar, y no crea los de salida.
    // Los declaramos todos aquí (si ya existen, Spring no los toca), con 3 particiones para que el join
    // entre orders e inventory-changes esté co-particionado.

    @Bean
    NewTopic ordersTopic() {
        return TopicBuilder.name(AnalyticsTopology.ORDERS).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic inventoryTopic() {
        return TopicBuilder.name(AnalyticsTopology.INVENTORY).partitions(3).replicas(1)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
                .config(TopicConfig.SEGMENT_MS_CONFIG, "60000")
                .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.01")
                .build();
    }

    @Bean
    NewTopic salesTopic() {
        return TopicBuilder.name(AnalyticsTopology.SALES_1M).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic enrichedTopic() {
        return TopicBuilder.name(AnalyticsTopology.ENRICHED).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic lowStockTopic() {
        return TopicBuilder.name(AnalyticsTopology.LOW_STOCK).partitions(3).replicas(1).build();
    }
}
