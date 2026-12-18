package com.example.dashboard.kafka;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Lo que el panel muestra de Kafka, con dos estilos de API:
 * <ul>
 *   <li><b>Admin</b> es asíncrona: devuelve KafkaFuture. Se adapta a Reactor con
 *       {@code Mono.fromCompletionStage(future.toCompletionStage())}, envuelto en {@code Mono.defer}
 *       para que la llamada a Kafka no empiece hasta la suscripción (evaluación perezosa, guía 3.2).</li>
 *   <li><b>KafkaConsumer</b> es bloqueante y no es seguro entre hilos: para leer mensajes se crea uno por
 *       petición y se ejecuta en {@code Schedulers.boundedElastic()}, nunca en el event loop (guía 3.5).</li>
 * </ul>
 */
@Service
public class KafkaInfoService implements DisposableBean {

    public record PartitionInfo(int partition, int leader, List<Integer> isr, long begin, long end) {
    }

    public record TopicInfo(String name, int partitions, int replicationFactor, String cleanupPolicy,
                            long messages, List<PartitionInfo> details) {
    }

    public record PartitionLag(String topic, int partition, long committed, long end, long lag) {
    }

    public record GroupInfo(String groupId, String state, int members, long totalLag, List<PartitionLag> partitions) {
    }

    public record Message(int partition, long offset, Instant timestamp, String key, Map<String, String> headers, String value) {
    }

    private final Map<String, Object> config;
    private final Admin admin;

    public KafkaInfoService(KafkaAdmin kafkaAdmin) {
        this.config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        Map<String, Object> adminConfig = new HashMap<>(config);
        // Si Kafka está caído, que el panel lo sepa en segundos (por defecto serían 60 s).
        adminConfig.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5_000);
        adminConfig.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 4_000);
        this.admin = Admin.create(adminConfig);
    }

    /** KafkaFuture → Mono perezoso. */
    private static <T> Mono<T> mono(java.util.function.Supplier<KafkaFuture<T>> call) {
        return Mono.defer(() -> Mono.fromCompletionStage(call.get().toCompletionStage()));
    }

    public Mono<Integer> brokerCount() {
        return mono(() -> admin.describeCluster().nodes()).map(java.util.Collection::size);
    }

    /** Topics de usuario con particiones, réplicas, política de limpieza y número de mensajes. */
    public Mono<List<TopicInfo>> topics() {
        return mono(() -> admin.listTopics().names())
                .map(names -> names.stream().filter(n -> !n.startsWith("_")).sorted().toList())
                .flatMap(names -> names.isEmpty() ? Mono.just(List.<TopicInfo>of()) : describe(names));
    }

    private Mono<List<TopicInfo>> describe(List<String> names) {
        return mono(() -> admin.describeTopics(names).allTopicNames()).flatMap(descriptions -> {
            List<TopicPartition> partitions = descriptions.values().stream()
                    .flatMap(d -> d.partitions().stream().map(p -> new TopicPartition(d.name(), p.partition())))
                    .toList();
            List<ConfigResource> resources = names.stream()
                    .map(n -> new ConfigResource(ConfigResource.Type.TOPIC, n)).toList();
            // Tres consultas independientes a Kafka, lanzadas a la vez con Mono.zip.
            return Mono.zip(
                    offsets(partitions, OffsetSpec.earliest()),
                    offsets(partitions, OffsetSpec.latest()),
                    mono(() -> admin.describeConfigs(resources).all())
            ).map(t -> names.stream()
                    .map(name -> topicInfo(descriptions.get(name), t.getT1(), t.getT2(), t.getT3()))
                    .toList());
        });
    }

    private TopicInfo topicInfo(TopicDescription d, Map<TopicPartition, ListOffsetsResultInfo> begin,
                                Map<TopicPartition, ListOffsetsResultInfo> end, Map<ConfigResource, Config> configs) {
        List<PartitionInfo> details = new ArrayList<>();
        long messages = 0;
        for (TopicPartitionInfo p : d.partitions()) {
            TopicPartition tp = new TopicPartition(d.name(), p.partition());
            long b = begin.get(tp).offset();
            long e = end.get(tp).offset();
            messages += e - b;
            details.add(new PartitionInfo(p.partition(), p.leader() == null ? -1 : p.leader().id(),
                    p.isr().stream().map(n -> n.id()).toList(), b, e));
        }
        Config config = configs.get(new ConfigResource(ConfigResource.Type.TOPIC, d.name()));
        String cleanup = config == null || config.get(TopicConfig.CLEANUP_POLICY_CONFIG) == null ? "delete"
                : config.get(TopicConfig.CLEANUP_POLICY_CONFIG).value();
        int rf = d.partitions().isEmpty() ? 0 : d.partitions().getFirst().replicas().size();
        return new TopicInfo(d.name(), d.partitions().size(), rf, cleanup, messages, details);
    }

    private Mono<Map<TopicPartition, ListOffsetsResultInfo>> offsets(List<TopicPartition> partitions, OffsetSpec spec) {
        Map<TopicPartition, OffsetSpec> query = partitions.stream().collect(Collectors.toMap(Function.identity(), tp -> spec));
        return mono(() -> admin.listOffsets(query).all());
    }

    /** Grupos de consumidores con su estado, miembros y lag por partición. */
    public Mono<List<GroupInfo>> groups() {
        return mono(() -> admin.listGroups(ListGroupsOptions.forConsumerGroups()).all())
                .flatMapMany(Flux::fromIterable)
                .map(GroupListing::groupId)
                .flatMap(this::group, 8)                  // como mucho 8 grupos consultados a la vez
                .sort(Comparator.comparing(GroupInfo::groupId))
                .collectList();
    }

    private Mono<GroupInfo> group(String groupId) {
        Mono<ConsumerGroupDescription> description = mono(() -> admin.describeConsumerGroups(List.of(groupId)).all())
                .map(m -> m.get(groupId));
        Mono<Map<TopicPartition, OffsetAndMetadata>> committed = mono(() ->
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata());

        return Mono.zip(description, committed).flatMap(t -> {
            Map<TopicPartition, OffsetAndMetadata> offsets = t.getT2();
            Mono<Map<TopicPartition, ListOffsetsResultInfo>> ends = offsets.isEmpty()
                    ? Mono.just(Map.of()) : offsets(List.copyOf(offsets.keySet()), OffsetSpec.latest());
            return ends.map(end -> {
                List<PartitionLag> lags = offsets.entrySet().stream()
                        .filter(e -> e.getValue() != null && end.containsKey(e.getKey()))
                        .map(e -> {
                            long last = end.get(e.getKey()).offset();
                            long done = e.getValue().offset();
                            return new PartitionLag(e.getKey().topic(), e.getKey().partition(), done, last, Math.max(0, last - done));
                        })
                        .sorted(Comparator.comparing(PartitionLag::topic).thenComparingInt(PartitionLag::partition))
                        .toList();
                long total = lags.stream().mapToLong(PartitionLag::lag).sum();
                return new GroupInfo(groupId, t.getT1().groupState().toString(), t.getT1().members().size(), total, lags);
            });
        }).onErrorResume(e -> Mono.empty());   // un grupo que desaparece a mitad de la consulta no rompe la lista
    }

    /**
     * Los últimos {@code limit} mensajes de un topic (de todas sus particiones, los más recientes primero).
     * Bloqueante: se ejecuta en boundedElastic con un consumidor de usar y tirar, sin group.id.
     */
    public Mono<List<Message>> lastMessages(String topic, int limit, boolean onlyCommitted) {
        return Mono.fromCallable(() -> readTail(topic, limit, onlyCommitted)).subscribeOn(Schedulers.boundedElastic());
    }

    /**
     * onlyCommitted = isolation.level=read_committed: se saltan los mensajes de transacciones abortadas o aún abiertas.
     * Con el valor por defecto (read_uncommitted) se ven todos (docs/04, laboratorio 07).
     */
    private List<Message> readTail(String topic, int limit, boolean onlyCommitted) {
        Properties props = new Properties();
        props.putAll(config);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5_000);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, onlyCommitted ? "read_committed" : "read_uncommitted");
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition())).toList();
            consumer.assign(partitions);
            Map<TopicPartition, Long> begin = consumer.beginningOffsets(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            for (TopicPartition tp : partitions) {
                consumer.seek(tp, Math.max(begin.get(tp), end.get(tp) - limit));
            }
            List<Message> messages = new ArrayList<>();
            Instant deadline = Instant.now().plusSeconds(3);
            while (Instant.now().isBefore(deadline)
                    && partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
                for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofMillis(200))) {
                    Map<String, String> headers = new LinkedHashMap<>();
                    for (Header h : r.headers()) {
                        headers.put(h.key(), h.value() == null ? null : printable(h.value()));
                    }
                    messages.add(new Message(r.partition(), r.offset(), Instant.ofEpochMilli(r.timestamp()),
                            r.key() == null ? null : new String(r.key(), StandardCharsets.UTF_8), headers,
                            r.value() == null ? null : new String(r.value(), StandardCharsets.UTF_8)));
                }
            }
            messages.sort(Comparator.comparing(Message::timestamp).thenComparingLong(Message::offset).reversed());
            return messages.size() > limit ? messages.subList(0, limit) : messages;
        }
    }

    /** Las cabeceras de la DLT con partición/offset son binarias (4 u 8 bytes): se muestran como número. */
    private static String printable(byte[] value) {
        String text = new String(value, StandardCharsets.UTF_8);
        boolean readable = text.chars().allMatch(c -> c >= 32 || c == '\n' || c == '\t');
        if (readable) {
            return text;
        }
        if (value.length == 4) {
            return String.valueOf(java.nio.ByteBuffer.wrap(value).getInt());
        }
        if (value.length == 8) {
            return String.valueOf(java.nio.ByteBuffer.wrap(value).getLong());
        }
        return "(" + value.length + " bytes)";
    }

    @Override
    public void destroy() {
        admin.close(Duration.ofSeconds(2));
    }
}
