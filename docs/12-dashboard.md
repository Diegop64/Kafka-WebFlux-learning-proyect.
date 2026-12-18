# 12 · El panel web (`dashboard`)

> **Teoría:** [04 · WebFlux (WebClient, SSE)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#webflux) · [03 · Project Reactor (zip, publish, timeouts)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#reactor) · [08 · Kafka (particiones, offsets, grupos y lag)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka) (guía web *Java concurrente, Reactor y Kafka*).

Un panel en http://localhost:8090 para hacer y ver todo sin consolas ni `curl`. Es otro servicio Spring Boot WebFlux,
así que su código también sirve para aprender: es un **gateway reactivo** y un cliente de la **API Admin de Kafka**.

```
navegador ──▶ dashboard :8090 ──/gw/...──────▶ order-service :8091, inventory-service :8092, analytics-service :8093
                  │                (WebClient; los SSE se reenvían tal cual)
                  └──/api/kafka/...─▶ Kafka :9092 (API Admin + un consumidor para leer mensajes)
```

El navegador solo habla con el puerto 8090, así que no hay problemas de CORS. La interfaz (`static/index.html`,
`styles.css`, `app.js`) es HTML, CSS y JavaScript sin librerías ni CDN: funciona sin internet.

## Arrancar

```powershell
docker compose up -d
# los tres servicios, cada uno en su terminal, y además:
cd G:\Kafka\dashboard; .\mvnw.cmd spring-boot:run
```

El panel arranca aunque falten servicios: los indicadores de arriba se ponen en rojo y cada pestaña dice qué falta.

## Recorrido guiado (15 minutos)

| Pestaña | Haz esto | Qué observar | Guía |
|---|---|---|---|
| **Resumen** | Mira los 4 indicadores | Verde = responde; el número es la latencia del ping | — |
| **Pedidos** | Crea un pedido de `sku-1` varias veces | Siempre la misma partición: la clave decide la partición | docs/02 |
| **Pedidos** | Generador: 2.000 pedidos, concurrencia 1 y luego 128 | Cambian los pedidos/s (`flatMap` con concurrencia) | docs/02 |
| **Pedidos** | Generador con 1 producto | Todo cae en una partición: *partición caliente* | docs/02 |
| **Inventario** | Deja la pestaña abierta mientras lanzas carga | Filas que parpadean: eventos SSE de `inventory-service` | docs/03 |
| **Pedidos → DLT** | Pulsa «Mensaje venenoso» y «Error de negocio» | Llegan a `orders.DLT` con la clase de la causa | docs/07 |
| **Pedidos → Inventario** | Pulsa «Pedido duplicado» 3 veces | `sku-dup` solo baja 1 por pulsación (consumidor idempotente) | docs/04 |
| **Analítica** | Lanza carga y elige un producto | Ranking (KTable), ventanas de 1 min, alertas de stock < 20 | docs/09 |
| **Kafka** | Para inventory-service y lanza 3.000 pedidos | El lag del grupo `inventory-service` sube; arráncalo y baja a 0 | docs/03 |
| **Mensajes** | Mira `inventory-changes` (200 últimos) ahora y a los pocos minutos | `compact`: quedan pocos mensajes por clave | docs/05 |
| **Mensajes** | Elige `orders.DLT` | Cabeceras `kafka_dlt-*` con la excepción, el topic y el offset original | docs/07 |
| **Mensajes** | Tras el lab 07, elige `lab-tx` y marca *solo confirmados* | Desaparecen los abortados y quedan huecos en los offsets (marcadores de transacción) | docs/04 |
| **Topología** | Pulsa «Actualizar» | `topology.describe()`: procesadores, stores y topics | docs/09 |

## Endpoints del panel

| Ruta | Qué hace |
|---|---|
| `GET /gw/health` | Estado de los 3 servicios y de Kafka (en paralelo con `Mono.zip`) |
| `POST /gw/orders`, `/gw/orders/random`, `/gw/orders/lab/{poison\|invalid\|flaky\|duplicate}` | Reenvía a order-service |
| `GET /gw/inventory`, `/gw/dlt`, `/gw/inventory/stream` (SSE) | Reenvía a inventory-service |
| `GET /gw/analytics/units-sold`, `/sales/{id}?minutes=`, `/topology`, `/sales/stream`, `/alerts/stream` | Reenvía a analytics-service |
| `GET /api/kafka/topics` | Topics con particiones, réplicas, `cleanup.policy`, y líder, ISR y offsets de cada partición |
| `GET /api/kafka/groups` | Grupos de consumidores con estado, miembros y lag por partición |
| `GET /api/kafka/topics/{topic}/messages?limit=20&committed=false` | Últimos mensajes de un topic (clave, cabeceras, valor); `committed=true` lee con `read_committed` |

Si un servicio está parado, el gateway responde **503** con `{"service": ..., "error": ...}` en lugar de colgarse.

## Recorrido por el código

| Fichero | Qué enseña |
|---|---|
| `gateway/WebClientConfig.java` | Dos `WebClient`: uno con `responseTimeout` para peticiones normales y otro **sin** timeout para SSE (un stream largo no es un error) |
| `gateway/GatewayController.java` | `exchangeToMono` para copiar estado y cuerpo; reenvío de SSE con `publish(...)` + `takeUntilOther` para el *keepalive* |
| `gateway/HealthController.java` | `Mono.zip` de 4 comprobaciones en paralelo, cada una con su `timeout` y `onErrorResume` |
| `kafka/KafkaInfoService.java` | API Admin: `listGroups`, `listConsumerGroupOffsets`, `listOffsets`, `describeConfigs`. `KafkaFuture` → `Mono` con `toCompletionStage()`. El consumidor (bloqueante) va en `Schedulers.boundedElastic()` |
| `static/app.js` | `EventSource` para los SSE, sondeo cada 3 s solo de la pestaña visible, todo el texto escapado (evita XSS) |

## Dos fallos reales que encontró el panel

Al probar el proyecto completo con el panel aparecieron dos errores. Están corregidos, y son buenas historias para
la entrevista porque ninguno lo detectaban los tests unitarios:

1. **Un mensaje venenoso tumbaba analytics-service.** Kafka Streams usa por defecto `LogAndFailExceptionHandler`:
   ante un mensaje que no puede deserializar, para la aplicación (estado `ERROR`). Inventory-service no tenía el
   problema porque usa `ErrorHandlingDeserializer` + DLT. Solución: `deserialization.exception.handler=LogAndContinueExceptionHandler`
   (ver docs/09).
2. **El reenvío de los SSE de analytics fallaba y el de inventory no.** Inventory envía `id:` en cada evento y
   analytics no. En Spring 7, `ServerSentEvent.builder().id(null)` lanza `NullPointerException`, así que el gateway
   solo copia `id` y `event` cuando existen (`GatewayController.copy`, con su test `SseCopyTest`).

## Notas

- La columna **Offsets** de la pestaña Kafka es *último offset − primer offset* por partición. Coincide con el número
  de mensajes en un topic normal, pero no en uno compactado (la compactación borra mensajes de en medio) ni en uno con
  transacciones (los marcadores de commit/abort ocupan offsets).
- Los grupos `analytics-sse-...-<uuid>` en estado *Empty* son de arranques anteriores de analytics-service (cada
  arranque crea su grupo para recibir todos los eventos). El panel los marca y se pueden ignorar.
- El stock puede quedar en negativo con mucha carga: el laboratorio no rechaza pedidos sin stock. Rechazarlos
  (y publicar un evento `OrderRejected`) es un buen ejercicio.
- Kafbat UI (puerto 8080) sigue disponible para lo que el panel no cubre: crear topics a mano, editar configuración,
  ver los brokers del clúster de 3 nodos.
