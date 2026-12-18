package com.example.labs.clients;

import com.example.labs.common.LabConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static com.example.labs.common.Console.info;
import static com.example.labs.common.Console.lesson;
import static com.example.labs.common.Console.step;
import static com.example.labs.common.Console.title;

/**
 * Lab 09 · Lag de un grupo de consumidores, calculado a mano con la API Admin.
 * lag = último offset escrito en la partición − último offset confirmado por el grupo.
 * Guía: docs/03-consumidor.md
 */
public final class LagLab {

    private LagLab() {
    }

    public static Map<TopicPartition, Long> lag(Admin admin, String groupId) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed =
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
        Map<TopicPartition, OffsetSpec> query = committed.keySet().stream()
                .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends = admin.listOffsets(query).all().get();

        Map<TopicPartition, Long> lag = new TreeMap<>(Comparator.comparing(TopicPartition::topic)
                .thenComparingInt(TopicPartition::partition));
        committed.forEach((tp, om) -> lag.put(tp, ends.get(tp).offset() - (om == null ? 0 : om.offset())));
        return lag;
    }

    public static void run(String bootstrap, String groupId) throws Exception {
        title("Lab 09 · Lag del grupo '" + groupId + "'");
        try (Admin admin = Admin.create(LabConfig.admin(bootstrap))) {
            step("Miembros y particiones asignadas");
            ConsumerGroupDescription group = admin.describeConsumerGroups(List.of(groupId)).all().get().get(groupId);
            if (group.members().isEmpty()) {
                info("(ningún consumidor conectado ahora mismo)");
            }
            for (MemberDescription m : group.members()) {
                info("%s @ %s -> %s", m.clientId(), m.host(), m.assignment().topicPartitions());
            }

            step("Lag por partición");
            Map<TopicPartition, Long> lag = lag(admin, groupId);
            lag.forEach((tp, l) -> info("%-28s lag=%d", tp, l));
            info("TOTAL: %d mensajes pendientes", lag.values().stream().mapToLong(Long::longValue).sum());
        }
        lesson("Lanza 2.000 pedidos (POST /api/orders/random?count=2000) y repite este lab: verás subir y bajar el lag.");
        lesson("Lo mismo desde la terminal: kafka-consumer-groups.sh --describe --group " + groupId);
    }
}
