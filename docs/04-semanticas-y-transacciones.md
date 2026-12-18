# 04 · Semánticas de entrega, idempotencia y transacciones

> **Teoría:** [08 · Apache Kafka (8.4 Semánticas de entrega)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> - **Pedidos → Pedido duplicado** y después **Inventario** (filtra `sku-dup`): el stock baja 1 por pulsación, no 2.
> - **Mensajes**, después del laboratorio 07, con el topic `lab-tx` (el de la transacción abortada):
>   la casilla **solo confirmados (read_committed)** cambia `isolation.level` del lector. Sin ella ves también los
>   mensajes abortados; con ella, no. Fíjate también en los **huecos** en los offsets: son los marcadores de
>   commit/abort que escribe la transacción (ocupan offset pero no son mensajes). Por eso la columna **Offsets** de la
>   pestaña Kafka no es exactamente el número de mensajes.

## Las tres semánticas

| Semántica | Cómo | Si el consumidor cae a mitad |
|---|---|---|
| Como mucho una vez | Commit **antes** de procesar | Se **pierde** el mensaje en curso |
| Al menos una vez | Commit **después** de procesar | Se **repite** el mensaje en curso |
| Exactamente una vez | Transacciones de Kafka (leer-procesar-escribir) | Ni se pierde ni se repite, **solo dentro de Kafka** |

En producción lo habitual es **al menos una vez + consumidor idempotente** (que tolere duplicados).

## Laboratorio 06 · Pérdida frente a duplicado

```powershell
.\mvnw.cmd -q compile exec:java "-Dexec.args=06-delivery"
```

Se escriben 10 mensajes; el consumidor "cae" en el 5 y otro del mismo grupo continúa. Resultado (verificado en el test):

- Como mucho una vez: **9** procesados, falta el 5.
- Al menos una vez: **11** procesados, el 5 aparece dos veces.

## Consumidor idempotente en `inventory-service`

`InventoryService.apply()` recuerda los últimos 10.000 ids de pedido. Pruébalo:

```powershell
curl.exe -X POST http://localhost:8091/api/orders/duplicate     # el mismo pedido, dos veces
curl.exe http://localhost:8092/api/inventory/sku-dup            # el stock solo ha bajado 1
```

En los logs: `Pedido ... duplicado: ya estaba procesado, se ignora`. En producción esto sería una restricción única
en base de datos (memoria = se olvida al reiniciar).

## Laboratorio 07 · Transacciones

```powershell
.\mvnw.cmd -q compile exec:java "-Dexec.args=07-transactions"
```

1. **Transacción abortada**: se escriben 3 mensajes y se aborta; luego 2 y se confirma. Un consumidor
   `read_uncommitted` ve 5; uno `read_committed` ve 2. Los abortados están en el log, pero se saltan.
   Compruébalo en **Mensajes** marcando y desmarcando *solo confirmados*.
2. **Leer-procesar-escribir exactamente una vez**: consume `lab-orders`, escribe los válidos en `lab-orders-validated`
   y confirma el offset leído con `sendOffsetsToTransaction(...)` **dentro de la misma transacción**.

`transactional.id` identifica al productor entre reinicios: si arranca otro con el mismo id, el anterior queda
"vallado" (*fenced*) y ya no puede escribir. Así se evitan escritores zombis.

> **Lección real de este proyecto.** Con un broker de un solo nodo, el topic interno `__transaction_state` no puede
> crearse con las 3 réplicas por defecto y `initTransactions()` se queda esperando `InitProducerId` hasta el timeout.
> Por eso `docker-compose.yml` fija `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1` y `..._MIN_ISR=1`, y el test
> del laboratorio configura su broker embebido igual. Lo mismo afecta a Kafka Streams con `exactly_once_v2`.

## Experimentos

1. En `TransactionsLab.exactlyOncePipeline`, lanza una excepción después de 3 envíos y antes del commit.
   Comprueba con un consumidor `read_committed` que en `lab-orders-validated` no aparece nada de esa vuelta.
2. Escribe en una base de datos en lugar de en Kafka. ¿Sigue siendo exactamente una vez? (No: necesitas idempotencia
   en el destino, o el patrón *outbox*.)
3. En inventory-service, ¿qué pasa si `apply()` descuenta el stock y después falla el envío a `inventory-changes`?
   El reintento verá el pedido como duplicado y el cambio no se publicará nunca. ¿Cómo lo arreglarías?

## Para la entrevista

- "¿Kafka garantiza exactly-once?" → Sí para flujos Kafka → Kafka (transacciones, Kafka Streams con `exactly_once_v2`).
  Hacia sistemas externos, al menos una vez + idempotencia en el destino.
- "¿Qué hace `enable.idempotence`?" → Numera los envíos de cada productor por partición para que el broker descarte
  duplicados de reintentos. No protege contra duplicados de la lógica de negocio.
