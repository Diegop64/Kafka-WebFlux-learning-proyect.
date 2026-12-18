# 09 · Kafka Streams en un servicio: `analytics-service`

> **Teoría:** [09 · Kafka Streams (9.6 Interactive queries)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka-streams) · [03 · Project Reactor (Schedulers, Sinks, backpressure)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#reactor) · [04 · WebFlux (SSE)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#webflux) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> - **Analítica**: ranking (consulta interactiva a `units-sold-store`), ventas por minuto de un producto
>   (`sales-per-minute-store`) y, en vivo, las ventanas y las alertas de stock bajo (SSE desde `LiveFeeds`).
> - **Topología**: `topology.describe()` de este servicio.
> - **Kafka → Topics**: los changelog topics `analytics-service-...-changelog` (compactados) que respaldan los stores.
> - **Kafka → Grupos**: `analytics-service` (la aplicación de Streams) y los grupos `analytics-sse-...` de `LiveFeeds`,
>   uno por arranque (los de arranques anteriores quedan en `Empty`).

## Qué hace

```
orders (clave productId)
  ├─ filter cantidad > 0
  ├─ groupByKey ─ aggregate ─────────────────────▶ store units-sold-store        (total por producto)
  ├─ groupByKey ─ ventana 1 min + 10 s de gracia ─▶ store sales-per-minute-store ─▶ topic product-sales-1m
  └─ leftJoin(inventory KTable) ─────────────────▶ topic orders-enriched

inventory-changes (KTable, compactado) ──────────▶ store inventory-store
  └─ toStream ─ filter stock < 20 ───────────────▶ topic low-stock-alerts
```

- `streams/AnalyticsTopology.java`: la topología, sin Spring (por eso se prueba con TopologyTestDriver).
- `config/StreamsConfig.java`: `@EnableKafkaStreams` y `spring.kafka.streams.application-id` hacen que Spring Boot
  cree y gestione el `KafkaStreams`. También declara los topics: Kafka Streams exige que los de entrada existan.
- **Co-partición**: `orders` e `inventory-changes` tienen 3 particiones y la misma clave (`productId`), así que el join
  no necesita repartición. Si tuvieran distinto número de particiones, la aplicación fallaría al arrancar.
- `processing.guarantee=exactly_once_v2`: el estado, el progreso y las salidas se confirman de forma atómica.

## Consultas interactivas (`web/AnalyticsController.java`)

La API lee los **state stores locales** con `KafkaStreamsInteractiveQueryService`, sin otra base de datos:

```powershell
curl.exe http://localhost:8093/api/analytics/units-sold                 # KeyValueStore: ranking
curl.exe "http://localhost:8093/api/analytics/sales/sku-1?minutes=15"   # WindowStore: ventas por minuto
curl.exe http://localhost:8093/api/analytics/stock/sku-1                # KTable materializada
curl.exe http://localhost:8093/api/analytics/topology                   # topology.describe()
```

Cada consulta va en `Mono.fromCallable(...).subscribeOn(Schedulers.boundedElastic())`: leer RocksDB es síncrono y,
si Streams está rebalanceando, Spring reintenta durante unos segundos. Nunca se hace en el event loop.
Si Streams no está listo: 503 con un mensaje.

## Puente Kafka → SSE (`kafka/LiveFeeds.java`)

```powershell
curl.exe -N http://localhost:8093/api/analytics/sales/stream     # ventas por minuto en vivo
curl.exe -N http://localhost:8093/api/analytics/alerts/stream    # alertas de stock bajo
curl.exe -X POST "http://localhost:8091/api/orders/random?count=2000&products=5"   # en otra terminal
```

Un `@KafkaListener` lee los topics de salida y emite en un `Sinks.many().multicast()`: **una** lectura de Kafka para
todos los navegadores. El `groupId` lleva un UUID para que cada instancia reciba todos los eventos.
El stream de ventas aplica `onBackpressureLatest()`: un cliente lento recibe el último valor, no se le acumula todo.

## Mensajes que no se pueden leer

Kafka Streams no tiene DLT automática como `@KafkaListener`. Si llega algo que no es JSON (botón **Mensaje
venenoso**), el comportamiento por defecto (`LogAndFailExceptionHandler`) es apagar el cliente: el estado pasa a
`ERROR` y las consultas interactivas fallan con *KafkaStreams is not running*. Por eso `application.properties`
configura `deserialization.exception.handler=LogAndContinueExceptionHandler`: lo registra en el log y sigue.
Para guardarlo en vez de perderlo, implementa tu propio `DeserializationExceptionHandler` que lo envíe a un topic.

> Experimento: comenta esa línea, arranca analytics-service y pulsa «Mensaje venenoso» en el panel: verás en el log
> `State transition from RUNNING to PENDING_ERROR` y la pestaña Analítica empezará a dar error.

## Escalar

Con varias instancias (`--server.port=8094`), Kafka Streams reparte las particiones: cada instancia tiene solo
**sus** claves en los stores. Una consulta por un producto que vive en otra instancia devolvería 404. La solución es
`application.server` + `getKafkaStreamsApplicationHostInfo(...)` para saber qué instancia tiene la clave y reenviar la
petición (ejercicio en docs/11).

## Experimentos

1. Para analytics-service, borra la carpeta de estado (`%TEMP%\kafka-streams\analytics-service`) y arráncalo: los stores
   se reconstruyen desde los changelog topics (búscalos en la pestaña Kafka del panel o en Kafbat UI:
   `analytics-service-...-changelog`). El ranking de **Analítica** vuelve con los mismos números.
2. Observa `orders-enriched`: `stockAtOrderTime` es el stock **antes** del pedido, porque inventory-service lo actualiza
   después de leerlo. ¿Cómo obtendrías el stock posterior?
3. Arranca una segunda instancia y consulta `/api/analytics/units-sold` en las dos: cada una ve una parte.
