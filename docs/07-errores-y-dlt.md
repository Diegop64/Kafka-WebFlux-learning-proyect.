# 07 · Errores, reintentos y DLT

> **Teoría:** [08 · Apache Kafka (riesgos de producción)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka) · [03 · Project Reactor (3.6 Errores)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#reactor) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> - **Pedidos → Laboratorios de errores**: los botones *Mensaje venenoso*, *Error de negocio*, *Fallo temporal* y
>   *Pedido duplicado* hacen lo mismo que los `curl` de abajo.
> - **DLT**: tabla con la causa real (`InvalidOrderException`, `DeserializationException`), la partición y el offset
>   de origen y el valor original. El número rojo de la pestaña es el total de mensajes en la DLT.
> - **Mensajes** con `orders.DLT`: todas las cabeceras `kafka_dlt-*` que añade `DeadLetterPublishingRecoverer`.
> - *Fallo temporal* no llega a la DLT: tras ~1,5 s `sku-flaky` aparece en **Inventario**. Los reintentos se ven en el log.

## El problema

Si un mensaje hace fallar al consumidor una y otra vez, y se reintenta para siempre, **bloquea su partición**:
los mensajes de detrás no se procesan nunca (*mensaje venenoso*). Hay que distinguir:

| Tipo de error | Ejemplo | Qué hacer |
|---|---|---|
| Transitorio | Base de datos caída un momento, timeout | Reintentar con espera creciente (backoff) |
| Permanente de negocio | Cantidad negativa | No reintentar: directo a la DLT |
| Permanente de formato | El mensaje no es JSON | No reintentar: directo a la DLT |

**DLT** (*dead letter topic*): topic donde se dejan los mensajes que no se pudieron procesar, con cabeceras que
explican el error, para revisarlos o reprocesarlos después. La partición sigue avanzando.

## Cómo está montado en `inventory-service`

- `application.properties`: `ErrorHandlingDeserializer` envuelve a `JacksonJsonDeserializer`. Sin él, un mensaje que
  no es JSON haría fallar el `poll()` en bucle, sin llegar al manejador de errores.
- `config/KafkaConfig.java`:
  - `DefaultErrorHandler` con `ExponentialBackOffWithMaxRetries(3)`: esperas de 500 ms, 1 s y 2 s.
  - `addNotRetryableExceptions(InvalidOrderException, DeserializationException)`: directos a la DLT.
  - `DeadLetterPublishingRecoverer` publica en `orders.DLT`, **misma partición** que el original.
  - Un `KafkaTemplate` con `DelegatingByTypeSerializer`: objetos → JSON, `byte[]` → tal cual (los bytes originales
    del mensaje venenoso).
- `kafka/DeadLetterListener.java` lee la DLT y expone `GET /api/dlt` con el motivo, la clase de la excepción, la causa
  original y la partición y offset de origen (cabeceras `kafka_dlt-*`).

## Pruébalo

```powershell
curl.exe -X POST http://localhost:8091/api/orders/poison     # no es JSON
curl.exe -X POST http://localhost:8091/api/orders/invalid    # cantidad -5
curl.exe -X POST http://localhost:8091/api/orders/flaky      # falla 2 veces y a la 3.ª funciona
curl.exe http://localhost:8092/api/dlt
```

Lo que verás en los logs de inventory-service (salida real de los tests):

```
Fallo en la entrega 1 del offset 0 (partición 2): Fallo temporal simulado (intento 1)
Fallo en la entrega 2 del offset 0 (partición 2): Fallo temporal simulado (intento 2)
partición 2 offset 0 -> ... pedido ... (1 x sku-flaky)                          ← a la tercera, bien

Fallo en la entrega 1 del offset 0 (partición 0): Cantidad no válida (-5) en el pedido ...
DLT: ...ListenerExecutionFailedException / causa ...InvalidOrderException (partición original 0, offset 0)

Fallo en la entrega 1 del offset 1 (partición 0): Unexpected character ('e' ...): was expecting double-quote...
DLT: ...DeserializationException ... failed to deserialize
```

También en el panel (**Mensajes** → `orders.DLT`, columna Cabeceras) o en Kafbat UI: topic `orders.DLT` → mensaje → pestaña Headers.

## Alternativa: `@RetryableTopic`

Spring Kafka ofrece reintentos **no bloqueantes**: el mensaje fallido se reenvía a topics de reintento
(`orders-retry-0`, `orders-retry-1`…) con espera, y la partición original sigue avanzando. A cambio, se pierde el orden
entre el mensaje reintentado y los siguientes. Con `DefaultErrorHandler` (lo de este proyecto) se mantiene el orden,
pero la partición espera mientras se reintenta.

## Experimentos

1. Quita `InvalidOrderException` de `addNotRetryableExceptions`: verás 3 reintentos inútiles antes de la DLT.
2. Cambia el backoff a 10 reintentos de 5 s y lanza `/flaky` seguido de 100 pedidos normales del mismo producto. ¿Qué
   les pasa a esos 100 mientras tanto?
3. Escribe un endpoint que reenvíe a `orders` los mensajes de la DLT (reprocesado tras corregir el bug).

## Para la entrevista

- "¿Qué haces con un mensaje que siempre falla?" → Clasificar el error: reintentos acotados con backoff para los
  transitorios, DLT directa para los permanentes, alertas sobre la DLT y una herramienta de reprocesado.
- "Reintento bloqueante o no bloqueante" → Bloqueante mantiene el orden por partición; no bloqueante (topics de
  reintento) no frena la partición pero rompe el orden.
