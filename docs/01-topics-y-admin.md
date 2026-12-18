# 01 · Topics y API Admin

> **Teoría:** [08 · Apache Kafka (8.1 Conceptos básicos)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> - Pestaña **Kafka → Topics**: todos los topics con particiones, réplicas, política de limpieza y offsets.
>   La barra de colores es el reparto por partición; pasa el ratón por un tramo para ver su líder, su ISR y sus offsets.
> - Los topics que empiezan por `_` (internos, como `__consumer_offsets`) no se muestran.
> - Es lo mismo que hace `TopicsLab` con la API Admin, pero en `dashboard/.../KafkaInfoService.java` y con Reactor.

## Conceptos

- **Topic**: categoría de eventos (`orders`). Es un **log**: los mensajes solo se añaden al final y no se modifican.
- **Partición**: cada topic se divide en particiones, logs independientes y ordenados. Son la unidad de
  **paralelismo** (un consumidor por partición dentro de un grupo) y de **orden** (solo hay orden dentro de una partición).
- **Offset**: posición de un mensaje dentro de su partición. Solo crece.
- **Réplicas, líder e ISR**: cada partición tiene un líder (atiende lecturas y escrituras) y réplicas en otros brokers.
  La ISR (*in-sync replicas*) es el conjunto de réplicas al día. Con un solo broker, réplicas = 1.
- **KRaft**: desde Kafka 4.0 los metadatos del clúster los gestiona un quórum de controladores Raft; ZooKeeper ya no existe.

## Laboratorio

```powershell
cd G:\Kafka\kafka-labs
.\mvnw.cmd -q compile exec:java "-Dexec.args=01-topics"
```

Código: `kafka-labs/src/main/java/com/example/labs/clients/TopicsLab.java`.

Qué hace y qué debes observar:

1. Crea todos los topics de los laboratorios. Si ya existen, lo indica y no los toca (`TopicExistsException`).
2. Describe `lab-orders`: para cada partición, líder, réplicas e ISR.
3. Muestra la configuración **no por defecto** de `lab-prices` (compactación, `segment.ms`…).
4. Lista los offsets inicial y final de cada partición. La diferencia es el número de mensajes.

## Lo mismo desde la línea de comandos

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
docker exec -it kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name inventory-changes
```

## Experimentos

1. Añade particiones a `lab-orders` (de 3 a 6) con `kafka-topics.sh --alter --partitions 6` (el panel muestra 6 en la
   pestaña Kafka a los 3 s) y vuelve a lanzar el lab 02. ¿Siguen los clientes en la misma partición que antes? (No: la partición es `hash(clave) % particiones`).
2. Intenta bajar de 6 a 3 particiones. Kafka no lo permite: ¿por qué tendría sentido que no lo permita?

## Para la entrevista

- "¿Cuántas particiones le pones a un topic?" → Las suficientes para el paralelismo de consumo que necesitas y
  el rendimiento objetivo, con margen. Se pueden añadir, pero no quitar, y añadir rompe el reparto por clave.
- "¿Qué pasa si un consumidor de un grupo no tiene partición?" → Se queda ocioso (salvo con share groups, KIP-932).
