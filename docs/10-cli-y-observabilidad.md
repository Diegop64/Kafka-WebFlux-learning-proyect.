# 10 · Línea de comandos y observabilidad

> **Teoría:** [08 · Apache Kafka](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka) · [10 · JVM y rendimiento](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#jvm) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> El panel cubre la parte de **consulta**; para **cambiar** cosas (crear topics, cambiar configuración, mover offsets)
> sigue haciendo falta la CLI o Kafbat UI. Equivalencias:
>
> | Comando | En el panel |
> |---|---|
> | `kafka-topics.sh --list` / `--describe` | **Kafka → Topics** (líder e ISR al pasar el ratón por la barra) |
> | `kafka-configs.sh --describe` | Solo `cleanup.policy`, en la columna Limpieza |
> | `kafka-console-consumer.sh --from-beginning` con `print.*` | **Mensajes** (últimos 20–200, con clave, partición, offset y cabeceras) |
> | `kafka-console-consumer.sh --isolation-level read_committed` | **Mensajes** → *solo confirmados* |
> | `kafka-consumer-groups.sh --describe` | **Kafka → Grupos** (lag por partición) |
> | `kafka-metadata-quorum.sh`, `--reset-offsets`, `--create`, `--alter` | No: CLI o Kafbat UI |
>
> En la entrevista te pueden pedir los comandos: practícalos aunque uses el panel.

Las herramientas de Kafka están dentro del contenedor, en `/opt/kafka/bin`. Desde PowerShell:

```powershell
docker exec -it kafka /opt/kafka/bin/<herramienta>.sh --bootstrap-server localhost:9092 ...
```

> **Opciones renombradas (KIP-1147, Kafka 4.2 en adelante).** En las herramientas de consola, `--property` pasa a ser
> `--formatter-property` en el consumidor y `--reader-property` en el productor; `--producer-property` y
> `--consumer-property` pasan a `--command-property`. Las antiguas siguen funcionando con aviso hasta Kafka 5.0.
> El broker del proyecto es 4.3.1, así que aquí se usan las nuevas.

## Topics

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pruebas --partitions 3 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name pruebas --add-config retention.ms=60000
```

## Consumir y producir desde la consola

```powershell
# Ver orders con clave, partición, offset y cabeceras
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning `
  --formatter-property print.key=true --formatter-property print.partition=true `
  --formatter-property print.offset=true --formatter-property print.headers=true

# Producir con clave (escribe: sku-9:{"id":"x1","productId":"sku-9","quantity":2,"createdAt":"2026-11-23T10:00:00Z"})
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders `
  --reader-property parse.key=true --reader-property key.separator=:
```

Producir así un mensaje mal formado es otra forma de probar la DLT (docs/07).

## Grupos de consumidores

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group inventory-service
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group inventory-service --members --verbose
```

`--describe` muestra por partición `CURRENT-OFFSET`, `LOG-END-OFFSET` y `LAG`: lo mismo que calcula el lab 09.

### Reprocesar: mover los offsets de un grupo

El grupo debe estar **parado** (para inventory-service). Primero `--dry-run` para ver qué haría:

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group inventory-service --topic orders --reset-offsets --to-earliest --dry-run
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group inventory-service --topic orders --reset-offsets --to-earliest --execute
# Otras opciones: --to-latest, --to-datetime 2026-11-23T09:00:00.000, --shift-by -100
```

## Clúster y metadatos

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
docker exec -it kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
docker exec -it kafka /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server localhost:9092 --describe --topic-list orders
```

## Kafbat UI (http://localhost:8080)

- **Topics**: mensajes con clave, cabeceras, partición y offset; configuración del topic.
- **Consumers**: grupos, miembros y lag por partición en tiempo real. Lanza 5.000 pedidos y mira el lag de inventory-service.
- **Brokers**: con el clúster de 3 nodos, mira cómo cambian los líderes al parar un broker (docs/06).

## Métricas que importan en producción

| Métrica | Dónde | Por qué |
|---|---|---|
| Lag del consumidor | Grupo / partición | Si crece sin parar, el consumidor no da abasto o está parado |
| `record-send-rate`, `request-latency-avg` | Productor | Rendimiento y latencia de envío |
| `batch-size-avg`, `compression-rate-avg` | Productor | Si los lotes son eficientes (lab 03) |
| Particiones sin réplicas suficientes (*under-replicated*) | Broker | Riesgo de pérdida de datos |
| Estado de Kafka Streams (`RUNNING`, `REBALANCING`) | Aplicación | Si se queda en `REBALANCING`, algo va mal |

Spring Boot publica las métricas de los clientes de Kafka en Micrometer: añade `spring-boot-starter-actuator` y
consulta `/actuator/metrics` (ejercicio en docs/11).
