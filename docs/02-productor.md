# 02 · El productor

> **Teoría:** [08 · Apache Kafka (8.2 El productor)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka) · [03 · Project Reactor (3.2 Ensamblaje y suscripción)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#reactor) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> - **Pedidos → Crear un pedido**: la respuesta dice la partición y el offset. Repite con `sku-1`: siempre la misma partición.
> - **Pedidos → Generador de carga**: pedidos/s y barras con el reparto por partición. Prueba concurrencia 1 y 128,
>   y luego 1 solo producto (todo va a una partición: *partición caliente*).
> - **Mensajes** con `orders`: clave `productId` y cabeceras `eventType` y `source` que pone `OrderPublisher`.

## Conceptos

| Configuración | Qué hace | Valor en este proyecto |
|---|---|---|
| clave del mensaje | Decide la partición: `hash(clave) % particiones`. Misma clave → misma partición → orden garantizado entre ellos | `productId` en order-service, `customerId` en kafka-labs |
| `acks` | Cuántas confirmaciones espera: `0` ninguna, `1` el líder, `all` todas las ISR | `all` |
| `enable.idempotence` | El broker descarta duplicados causados por reintentos y mantiene el orden. Por defecto `true` desde Kafka 3.0 | `true` (explícito) |
| `linger.ms` / `batch.size` | Cuánto esperar para llenar un lote y su tamaño máximo. Más lote = más rendimiento, algo más de latencia | `10` ms / 64 KB |
| `compression.type` | Comprime cada lote | `zstd` |
| `delivery.timeout.ms` | Tiempo total para entregar un mensaje, reintentos incluidos (120 s por defecto) | por defecto |
| `max.block.ms` | Cuánto puede **bloquear** `send()` si no hay metadatos o el buffer está lleno (60 s por defecto) | `2000` |

> **Lección real de este proyecto.** Al escribir la configuración de order-service puse `delivery.timeout.ms=30000`
> y el productor no arrancaba: `ConfigException: delivery.timeout.ms should be equal to or larger than
> linger.ms + request.timeout.ms`. Con `linger.ms=10` y `request.timeout.ms=30000` (por defecto), el mínimo era
> 30010. Lo detectó el test de integración. Cuando cambies tiempos del productor, revisa esa relación.

## En `order-service`

- `kafka/OrderPublisher.java`: clave `productId`, cabeceras `eventType` y `source`, `Mono.fromFuture(() -> ...)`
  (la versión con Supplier es **perezosa**: no envía hasta la suscripción) y `timeout(5s)`.
- `application.properties`: todas las opciones de la tabla, comentadas.
- La respuesta de `POST /api/orders` incluye la **partición y el offset**: lanza varios pedidos del mismo producto
  y comprueba que siempre caen en la misma partición.

```powershell
curl.exe -X POST http://localhost:8091/api/orders -H "Content-Type: application/json" -d "{\"productId\":\"sku-1\",\"quantity\":1}"
curl.exe -X POST "http://localhost:8091/api/orders/random?count=5000&products=20&concurrency=64"
```

El generador devuelve el reparto por partición y los pedidos por segundo (en el panel, las barras de **Pedidos**). Prueba con `concurrency=1` y con
`concurrency=128`: es el segundo parámetro de `flatMap` (cuántos envíos en vuelo a la vez).

## Laboratorios

```powershell
.\mvnw.cmd -q compile exec:java "-Dexec.args=02-producer"
.\mvnw.cmd -q compile exec:java "-Dexec.args=03-producer-tuning"
```

- **02**: envío síncrono con clave (cada cliente siempre en su partición), envío asíncrono con callback
  (1.000 mensajes en vuelo) y envío sin clave (el *sticky partitioner* llena un lote por partición).
- **03**: 50.000 mensajes con tres configuraciones. Compara tiempo, tamaño medio de lote (`batch-size-avg`),
  mensajes por petición y tasa de compresión (`compression-rate-avg`: 0,20 significa que ocupa el 20 %).

## Experimentos

1. En `order-service`, pon `linger.ms=0` y `compression-type=none`, reinicia y repite el generador con 20.000 pedidos.
2. Para Kafka (`docker compose stop kafka`) y crea un pedido desde el panel: el indicador `kafka` se pone en rojo y
   el pedido devuelve un error. Con `max.block.ms=2000` y `timeout(5s)` la API
   responde con error en segundos. ¿Qué pasaría con los valores por defecto (60 s) dentro de un event loop?
3. Cambia la clave a `null` en `OrderPublisher`. ¿Qué garantía pierdes?

## Para la entrevista

- "¿Cómo garantizas el orden?" → Clave por entidad (misma partición) y productor idempotente.
- "¿`acks=all` basta para no perder datos?" → Con `min.insync.replicas=2` y factor de replicación 3, sí ante la
  caída de un broker (docs/06). Con un solo broker, `acks=all` equivale a `acks=1`.
- "¿Por qué el envío no es instantáneo?" → `send()` deja el mensaje en un buffer; un hilo interno lo agrupa en lotes.
