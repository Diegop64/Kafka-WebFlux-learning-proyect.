# 11 · Retos y preguntas de entrevista

> **Teoría:** [13 · Banco de preguntas de entrevista](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#entrevista) · [11 · Diseño: pipeline de analítica](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#diseno) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> Varios retos se pueden comprobar en el panel (*Pedidos*, *Inventario*, *DLT*, *Kafka*). Y el propio panel tiene retos
> al final de esta guía.

Retos para hacer tú, de menos a más. Cada uno se apoya en algo que ya existe en el proyecto.

## Retos

1. **Validar stock antes de aceptar.** Hoy el stock puede quedar en negativo. Haz que inventory-service rechace el
   pedido si no hay stock y publique un evento `OrderRejected` en un topic nuevo. ¿Clave? ¿Particiones?
2. **Persistencia real.** Sustituye el `ConcurrentHashMap` de inventory-service por PostgreSQL. Si usas JDBC, piensa en
   qué hilo se ejecuta el listener (no es un event loop) y haz que la idempotencia sea una restricción única.
3. **Outbox.** Arregla el problema de docs/04 (stock descontado pero cambio no publicado) guardando el cambio y el evento
   en la misma transacción de base de datos y publicándolo después.
4. **Reprocesar la DLT.** Endpoint `POST /api/dlt/replay` que reenvíe a `orders` los mensajes de `orders.DLT`.
5. **`@RetryableTopic`.** Cambia la estrategia de reintentos a no bloqueante y compara el orden de procesado con
   `/flaky` seguido de 10 pedidos del mismo producto.
6. **Métricas.** Añade `spring-boot-starter-actuator` a los servicios y localiza en `/actuator/metrics` el lag
   (métricas que empiezan por `kafka.consumer.fetch.manager.records.lag`) y la tasa de envío del productor.
7. **Ventanas con resultado final.** En analytics-service, emite solo el resultado final de cada minuto con
   `suppress(untilWindowCloses(...))` a un topic nuevo, y pruébalo con TopologyTestDriver.
8. **Interactive queries distribuidas.** Arranca 2 instancias de analytics-service con `application.server` y haz que
   `/units-sold/{id}` reenvíe la petición (con `WebClient`) a la instancia que tiene la clave.
9. **Esquemas.** Añade un campo `customerId` al pedido sin romper a los consumidores antiguos. ¿Qué cambia si además
   quisieras quitar `createdAt`?
10. **Clúster.** Con `docker-compose.cluster.yml`, apunta los tres servicios al clúster, crea `orders` con RF=3 y para un
    broker mientras el generador de carga está enviando. ¿Se pierde algún pedido?

11. **Panel: reprocesar desde la DLT.** Cuando hagas el reto 4, añade un botón en la pestaña DLT que llame a tu
    endpoint a través del gateway (`GatewayController`).
12. **Panel: resetear offsets.** Añade a `KafkaInfoService` un método que use `Admin.alterConsumerGroupOffsets` para
    llevar un grupo **parado** al principio, y un botón en la pestaña Kafka. ¿Qué pasa si el grupo está activo?
13. **Panel: métricas del productor.** Con el reto 6 hecho, muestra en el resumen `record-send-rate` de order-service.

## Preguntas que este proyecto te permite responder con ejemplos propios

| Pregunta | Dónde lo has visto |
|---|---|
| ¿Cómo garantizas el orden de los eventos de una entidad? | Clave `productId` en `OrderPublisher`; test `elGeneradorDeCargaRepartePorParticiones` |
| ¿Qué pasa si un consumidor cae a mitad de un mensaje? | Lab 06: 9 frente a 11 mensajes procesados |
| ¿Cómo evitas procesar dos veces un evento? | Consumidor idempotente en `InventoryService`; `/duplicate` |
| ¿Qué haces con un mensaje que siempre falla? | `DefaultErrorHandler` + DLT; `/poison`, `/invalid`, `/flaky` |
| ¿Exactly-once en Kafka? ¿Hasta dónde llega? | Lab 07 y `exactly_once_v2` en analytics-service |
| ¿Para qué sirve un topic compactado? | `inventory-changes` leído como KTable |
| ¿Cuándo usarías Kafka Streams y cuándo un consumidor normal? | inventory-service (consumidor con efectos) frente a analytics-service (agregados, ventanas, joins) |
| ¿Qué es la repartición? | `StatefulTopology` y `JoinsTopology`, y su `describe()` |
| ¿Cómo sirves datos agregados en tiempo real a un navegador? | Interactive queries + SSE con un Sink compartido |
| ¿Cómo publicas en Kafka desde WebFlux sin bloquear? | `Mono.fromFuture(() -> kafkaTemplate.send(...))`, `max.block.ms`, `timeout` |
| ¿Cómo pruebas código con Kafka? | Broker embebido (`@EmbeddedKafka`) y `TopologyTestDriver` |
| Un error de configuración que te haya pasado | `delivery.timeout.ms` (docs/02) y `__transaction_state` con un solo broker (docs/04) |
| Un fallo que solo apareció al probarlo todo junto | Mensaje venenoso que paraba Kafka Streams (`LogAndFailExceptionHandler`, docs/09) y `ServerSentEvent.builder().id(null)` en Spring 7 (docs/12) |
| ¿Cómo consultas el estado de Kafka desde una aplicación? | `KafkaInfoService` del panel: API Admin (`listGroups`, `listConsumerGroupOffsets`, `listOffsets`) adaptada a Reactor |
| ¿Cómo agregas varios servicios en una sola API reactiva? | `GatewayController` y `HealthController`: `WebClient`, `Mono.zip`, `timeout`, `onErrorResume`, reenvío de SSE |
