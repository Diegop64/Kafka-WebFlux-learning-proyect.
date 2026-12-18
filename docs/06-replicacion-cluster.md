# 06 · Replicación y clúster de 3 brokers

> **Teoría:** [08 · Apache Kafka (8.1, réplicas e ISR)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> - Arranca el panel apuntando al clúster:
>   `.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--spring.kafka.bootstrap-servers=localhost:19092,localhost:29092,localhost:39092"`
>   (desde `G:\Kafka\dashboard`). Pasa el ratón por el indicador `kafka`: dice cuántos brokers ve.
> - **Kafka → Topics**: columna **Réplicas** (factor de replicación) y, al pasar el ratón por cada tramo de la barra,
>   el **líder** y la **ISR** de esa partición. Es lo que necesitas para el experimento de abajo sin `--describe`.

## Conceptos

- **Factor de replicación** (RF): cuántas copias tiene cada partición. En producción, 3.
- **Líder**: la réplica que atiende escrituras y lecturas. Las demás (*followers*) copian del líder.
- **ISR**: réplicas al día. Una réplica que se retrasa sale de la ISR.
- **`min.insync.replicas`**: mínimo de réplicas en la ISR para aceptar una escritura con `acks=all`. Con RF=3 y
  `min.insync.replicas=2`, el clúster tolera la caída de 1 broker sin perder datos confirmados; si caen 2, los
  productores con `acks=all` reciben `NotEnoughReplicasException` (prefiere no escribir a escribir sin copia).
- **Quórum KRaft**: los controladores votan con Raft. Con 3 votantes, el quórum sobrevive a la caída de 1.

## Arrancar el clúster

```powershell
cd G:\Kafka
docker compose down                                       # para el entorno de 1 broker
docker compose -f docker-compose.cluster.yml up -d
docker compose -f docker-compose.cluster.yml ps           # kafka-1, kafka-2, kafka-3 "healthy"
```

Para los laboratorios, apunta al clúster:

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS="localhost:19092,localhost:29092,localhost:39092"
cd kafka-labs
.\mvnw.cmd -q compile exec:java "-Dexec.args=01-topics"
```

> Los topics de los labs se crean con RF=1 (pensados para 1 broker). Para este laboratorio crea uno replicado:
>
> ```powershell
> docker exec -it kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --create --topic replicado --partitions 3 --replication-factor 3
> docker exec -it kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic replicado
> ```

## Experimento guiado: tumbar brokers

1. Describe `replicado`: cada partición tiene un líder distinto y `Isr: 1,2,3` (en algún orden).
2. Abre un consumidor de consola en una terminal:
   ```powershell
   docker exec -it kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:9092 --topic replicado --from-beginning
   ```
3. En otra, un productor con `acks=all`:
   ```powershell
   docker exec -it kafka-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-1:9092 --topic replicado --command-property acks=all
   ```
   (En versiones anteriores a 4.2 la opción era `--producer-property`.)
4. `docker stop kafka-3`. Vuelve a describir el topic (o mira `replicado` en el panel, que se refresca cada 3 s): las particiones que lideraba kafka-3 tienen nuevo líder y la ISR
   ya no incluye el 3. El productor sigue funcionando (quedan 2 réplicas ≥ `min.insync.replicas`).
5. `docker stop kafka-2`. Escribe en el productor: verás errores `NOT_ENOUGH_REPLICAS`. Es lo correcto: con una sola
   copia, Kafka se niega a confirmar.
6. `docker start kafka-2 kafka-3` y describe otra vez: las réplicas vuelven a la ISR cuando se ponen al día.
7. `docker exec -it kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:9092 describe --status`
   muestra el líder del quórum KRaft. Para el nodo que sea líder y repite: se elige otro.

## Para la entrevista

- "¿Qué configuración usarías para no perder datos?" → RF=3, `min.insync.replicas=2`, `acks=all`, productor idempotente
  y `unclean.leader.election.enable=false` (por defecto).
- "¿Qué pasa si cae el líder de una partición?" → El controlador elige un nuevo líder entre las réplicas de la ISR; los
  clientes refrescan metadatos y reintentan.
