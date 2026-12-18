package com.example.labs.clients;

import com.example.labs.common.Events;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.lesson;
import static com.example.labs.common.Console.step;
import static com.example.labs.common.Console.title;

/**
 * Lab 01 · Topics con la API Admin: crear, describir (líder, réplicas, ISR), leer configuración y offsets.
 * Guía: docs/01-topics-y-admin.md
 */
public final class TopicsLab {

    public static final String SEMANTICS = "lab-semantics";
    public static final String TX = "lab-tx";
    public static final String VALIDATED = "lab-orders-validated";

    private TopicsLab() {
    }

    /** Todos los topics que usan los laboratorios. Idempotente: si ya existen, no pasa nada. */
    public static List<NewTopic> labTopics() {
        Map<String, String> compacted = Map.of(
                TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT,
                // Valores muy bajos SOLO para que la compactación se vea en local en un par de minutos.
                TopicConfig.SEGMENT_MS_CONFIG, "10000",
                TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.01",
                TopicConfig.DELETE_RETENTION_MS_CONFIG, "10000");
        return List.of(
                new NewTopic(Events.ORDERS, 3, (short) 1),
                new NewTopic(Events.PAYMENTS, 3, (short) 1),
                new NewTopic(Events.PRODUCTS, 3, (short) 1).configs(compacted),
                new NewTopic(CompactionLab.TOPIC, 1, (short) 1).configs(compacted),
                new NewTopic(SEMANTICS, 1, (short) 1),
                new NewTopic(TX, 1, (short) 1),
                new NewTopic(VALIDATED, 3, (short) 1));
    }

    public static void createAll(Admin admin) throws InterruptedException {
        for (NewTopic topic : labTopics()) {
            try {
                admin.createTopics(List.of(topic)).all().get();
                info("creado  %-22s particiones=%d", topic.name(), topic.numPartitions());
            } catch (ExecutionException e) {
                if (e.getCause() instanceof TopicExistsException) {
                    info("existe  %-22s (no se toca)", topic.name());
                } else {
                    throw new IllegalStateException(e.getCause());
                }
            }
        }
    }

    public static void run(String bootstrap) throws Exception {
        title("Lab 01 · Topics y API Admin");
        try (Admin admin = Admin.create(com.example.labs.common.LabConfig.admin(bootstrap))) {
            info("Clúster %s con %d broker(s)", admin.describeCluster().clusterId().get(),
                    admin.describeCluster().nodes().get().size());

            step("1. Crear los topics de los laboratorios");
            createAll(admin);

            step("2. Describir " + Events.ORDERS + ": quién es líder de cada partición, réplicas e ISR");
            TopicDescription description = admin.describeTopics(List.of(Events.ORDERS)).allTopicNames().get().get(Events.ORDERS);
            for (TopicPartitionInfo p : description.partitions()) {
                info("partición %d  líder=%s  réplicas=%s  isr=%s", p.partition(), p.leader().id(),
                        p.replicas().stream().map(n -> n.id()).toList(), p.isr().stream().map(n -> n.id()).toList());
            }
            lesson("ISR = réplicas al día. Con acks=all, el líder espera a todas las ISR antes de confirmar.");

            step("3. Configuración NO por defecto de " + CompactionLab.TOPIC);
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, CompactionLab.TOPIC);
            Config config = admin.describeConfigs(List.of(resource)).all().get().get(resource);
            config.entries().stream()
                    .filter(e -> e.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG)
                    .forEach(e -> info("%s = %s", e.name(), e.value()));

            step("4. Offsets: el primero disponible y el siguiente que se escribirá, por partición");
            Map<TopicPartition, OffsetSpec> earliest = new HashMap<>();
            Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
            for (TopicPartitionInfo p : description.partitions()) {
                TopicPartition tp = new TopicPartition(Events.ORDERS, p.partition());
                earliest.put(tp, OffsetSpec.earliest());
                latest.put(tp, OffsetSpec.latest());
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> first = admin.listOffsets(earliest).all().get();
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> last = admin.listOffsets(latest).all().get();
            first.keySet().stream().sorted(java.util.Comparator.comparingInt(TopicPartition::partition)).forEach(tp ->
                    info("%s  desde=%d  hasta=%d  mensajes=%d", tp, first.get(tp).offset(), last.get(tp).offset(),
                            last.get(tp).offset() - first.get(tp).offset()));
            lesson("'hasta' es el log-end-offset: el offset que recibirá el próximo mensaje.");
        }
    }
}
