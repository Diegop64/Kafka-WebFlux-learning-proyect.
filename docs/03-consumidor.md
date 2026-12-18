# 03 · El consumidor, los grupos y el lag

> **Teoría:** [08 · Apache Kafka (8.3 El consumidor)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka) · [01 · Concurrencia en la JVM (pools e hilos)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#concurrencia) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> - **Kafka → Grupos**: cada grupo con su estado (`Stable`, `Empty`…), número de miembros y lag por partición.
>   `inventory-service` debe tener 3 miembros (concurrencia 3) y lag 0.
> - **Experimento de lag sin consola**: para inventory-service (su indicador se pone en rojo y su grupo pasa a `Empty`),
>   lanza 3.000 pedidos en **Pedidos**, mira el lag subir en **Kafka** y vuelve a arrancarlo: baja a 0 en segundos.
> - Con una segunda instancia (abajo) verás 6 miembros para 3 particiones.

## Conceptos

- **Grupo de consumidores** (`group.id`): los miembros se reparten las particiones; cada partición la lee **un solo**
  miembro. Distintos grupos leen el mismo topic de forma independiente, cada uno con sus offsets.
- **Bucle de `poll()`**: el consumidor pide lotes. Si pasa más de `max.poll.interval.ms` (5 min por defecto) entre dos
  `poll()`, el grupo lo da por muerto y reparte sus particiones.
- **Commit**: guardar hasta dónde se ha procesado (topic interno `__consumer_offsets`). Al reiniciar se sigue desde ahí.
- **Rebalanceo**: redistribución de particiones cuando alguien entra o sale. El protocolo nuevo (KIP-848, GA en
  Kafka 4.0) lo coordina el broker de forma incremental; el cliente lo activa con `group.protocol=consumer`.
- **Lag**: último offset escrito − último offset confirmado. Es la métrica principal de salud de un consumidor.
- **No es thread-safe**: un `KafkaConsumer` se usa desde un único hilo. `wakeup()` es la excepción.

## En `inventory-service`

`spring.kafka.listener.concurrency=3` crea 3 consumidores (3 hilos), uno por partición de `orders`.
Los logs muestran qué hilo procesa qué partición:

```
[ntainer#0-1-C-1] partición 1 offset 42 -> OrderCreated pedido ... (3 x sku-7)
```

**Experimento de rebalanceo con Spring**: arranca una segunda instancia en otro puerto.

```powershell
cd G:\Kafka\inventory-service
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--server.port=8095"
```

Ahora hay 6 consumidores para 3 particiones (el panel muestra 6 miembros en el grupo): verás en los logs cómo se reparten y que 3 se quedan sin partición.
Para la segunda instancia (Ctrl+C) y observa el rebalanceo de vuelta. Cada instancia tiene su propio inventario
en memoria: ¿qué problema de diseño muestra eso?

## Laboratorios

```powershell
# En 2 o 3 terminales a la vez, mismo grupo y distinto nombre:
.\mvnw.cmd -q compile exec:java "-Dexec.args=04-consumer grupo-a consumidor-1"
.\mvnw.cmd -q compile exec:java "-Dexec.args=04-consumer grupo-a consumidor-2"
# Con el protocolo de rebalanceo nuevo (KIP-848):
.\mvnw.cmd -q compile exec:java "-Dexec.args=04-consumer grupo-b c1 kip848"

.\mvnw.cmd -q compile exec:java "-Dexec.args=05-replay 10"       # releer todo y los últimos 10 minutos
.\mvnw.cmd -q compile exec:java "-Dexec.args=09-lag inventory-service"
```

- **04** (`ConsumerLab`): commit manual tras cada lote, `ConsumerRebalanceListener` (verás ASIGNADAS / REVOCADAS),
  commit en `onPartitionsRevoked` y cierre ordenado con `wakeup()` al pulsar Ctrl+C.
- **05** (`ReplayLab`): `assign()` sin grupo, `seekToBeginning` y `offsetsForTimes` para empezar en una fecha.
- **09** (`LagLab`): calcula el lag con la API Admin y lista los miembros del grupo.

Prueba: para inventory-service, lanza `POST /api/orders/random?count=3000`, ejecuta el lab 09 (lag ≈ 3000),
arranca inventory-service y repite el lab: el lag baja a 0.

## Experimentos

1. En `ConsumerLab`, mueve `consumer.commitSync()` antes del `for`. ¿Qué semántica tienes ahora? (docs/04)
2. Añade un `Thread.sleep(400_000)` en el procesado y pon `max.poll.interval.ms=10000`. Observa el rebalanceo en bucle.
3. Resetea el grupo de inventory-service al principio (docs/10) y arráncalo: reprocesará todo. ¿Qué evita que el
   stock se descuente dos veces? (Pista: solo la memoria de ids procesados, que se pierde al reiniciar).

## Para la entrevista

- "¿Cuál es el paralelismo máximo de un grupo?" → El número de particiones.
- "¿Auto-commit o manual?" → Manual tras procesar (al menos una vez). El auto-commit puede confirmar mensajes que
  aún no has procesado si procesas de forma asíncrona.
- "¿Cómo reprocesas los últimos 2 días?" → `kafka-consumer-groups.sh --reset-offsets --to-datetime` con el grupo parado,
  u `offsetsForTimes` + `seek` en código. Siempre que la retención del topic lo cubra.
