# Kafka de cero a producción: proyecto de aprendizaje

Proyecto práctico para aprender **Apache Kafka, Kafka Streams y Spring WebFlux** con ejemplos que se pueden
ejecutar, romper y observar. Todo el código está comentado en español y cada concepto tiene un laboratorio y un test.

```
                POST /api/orders                      GET /api/inventory/stream (SSE)
 navegador ───────────────▶ order-service ──┐        ┌──▶ inventory-service ──▶ inventory-changes (compactado)
                            (WebFlux, 8091) │        │     (8092) reintentos,          │
                                            ▼        │     DLT, idempotencia            │
                                     [ topic orders ]─┘          │                      │
                                      3 particiones              ▼                      │
                                      clave=productId       orders.DLT                  │
                                            │                                           │
                                            └──────────▶ analytics-service ◀────────────┘
                                                         (Kafka Streams + WebFlux, 8093)
                                                         agregados, ventanas, join, alertas,
                                                         interactive queries y SSE

 dashboard (8090): panel web que lo muestra todo sin consolas: pedidos, stock y ventas en vivo,
                   topics, grupos y lag, visor de mensajes, DLT y topología.

 kafka-labs: laboratorios con el cliente oficial de Kafka, sin Spring (productor, consumidor,
             transacciones, compactación, lag…) y 4 topologías de Kafka Streams.
```

## Guía web de teoría

La teoría (con analogías, glosario y tests) está en la guía web **[Java concurrente, Reactor y Kafka](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v)**.
Cada apartado tiene recuadros *En tu proyecto* que apuntan a ficheros, endpoints y laboratorios de este repositorio,
y su módulo [**P · Tu proyecto G:\Kafka**](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#tu-proyecto) relaciona cada concepto con dónde verlo aquí.
Cada guía de `docs/` empieza con un enlace a su módulo de teoría.

## Qué hay en cada carpeta

| Carpeta | Qué es | Qué aprendes |
|---|---|---|
| `order-service` | API WebFlux que publica pedidos | Claves y particiones, cabeceras, `acks`, idempotencia, lotes, compresión, generador de carga |
| `inventory-service` | Consumidor con Spring Kafka | Grupos, concurrencia, reintentos con backoff, DLT, mensajes venenosos, consumidor idempotente, topic compactado, SSE |
| `analytics-service` | Kafka Streams dentro de Spring Boot | KTable, agregados, ventanas, joins, state stores, interactive queries, exactly-once, puente Kafka → SSE |
| `dashboard` | Panel web (WebFlux + HTML/JS sin dependencias) | Gateway con `WebClient`, reenvío de SSE, API Admin de Kafka con Reactor (topics, grupos, lag, mensajes) |
| `kafka-labs` | 11 laboratorios de consola + tests | La API cruda de Kafka: Admin, productor, consumidor, semánticas de entrega, transacciones, compactación, lag, Streams |
| `docs/` | Una guía por tema | Teoría breve, qué ejecutar, qué observar, experimentos y preguntas de entrevista |
| `curls/` | Peticiones listas | `peticiones.http` (IntelliJ) y `comandos.md` (curl en PowerShell) |
| `docker-compose.yml` | 1 broker + Kafbat UI | Entorno diario |
| `docker-compose.cluster.yml` | 3 brokers + Kafbat UI | Replicación, ISR y caídas de brokers |

## Arranque rápido

Requisitos: **JDK 21** y **Docker Desktop** (instrucciones en [docs/00-arranque.md](docs/00-arranque.md)).

```powershell
cd G:\Kafka
docker compose up -d                                   # Kafka 4.3.1 + Kafbat UI en http://localhost:8080

# Una terminal por servicio:
cd order-service;     .\mvnw.cmd spring-boot:run
cd inventory-service; .\mvnw.cmd spring-boot:run
cd analytics-service; .\mvnw.cmd spring-boot:run
cd dashboard;         .\mvnw.cmd spring-boot:run      # panel en http://localhost:8090

# Abre http://localhost:8090 y usa el panel. O, desde consola:
curl.exe -X POST "http://localhost:8091/api/orders/random?count=500&products=5"
curl.exe http://localhost:8093/api/analytics/units-sold
```

Todos los tests (usan un broker Kafka embebido, **no necesitan Docker**): `.\mvnw.cmd test` desde `G:\Kafka`.

## Ruta de aprendizaje

| # | Guía | Práctica |
|---|---|---|
| 0 | [Arranque y herramientas](docs/00-arranque.md) | Docker, servicios, IntelliJ, tests |
| 1 | [Topics y API Admin](docs/01-topics-y-admin.md) | `kafka-labs` 01 |
| 2 | [El productor](docs/02-productor.md) | `kafka-labs` 02 y 03, `order-service` |
| 3 | [El consumidor, grupos y lag](docs/03-consumidor.md) | `kafka-labs` 04, 05 y 09, `inventory-service` |
| 4 | [Semánticas de entrega y transacciones](docs/04-semanticas-y-transacciones.md) | `kafka-labs` 06 y 07, `/api/orders/duplicate` |
| 5 | [Compactación](docs/05-compactacion.md) | `kafka-labs` 08, `inventory-changes` |
| 6 | [Replicación y clúster de 3 brokers](docs/06-replicacion-cluster.md) | `docker-compose.cluster.yml` |
| 7 | [Errores, reintentos y DLT](docs/07-errores-y-dlt.md) | `inventory-service` |
| 8 | [Kafka Streams: laboratorios](docs/08-kafka-streams-labs.md) | `kafka-labs` 10 y 11 + `TopologiesTest` |
| 9 | [Kafka Streams en un servicio](docs/09-kafka-streams-servicio.md) | `analytics-service` |
| 10 | [Línea de comandos y observabilidad](docs/10-cli-y-observabilidad.md) | CLI dentro del contenedor, Kafbat UI |
| 11 | [Retos y preguntas de entrevista](docs/11-retos-y-entrevista.md) | Ejercicios para hacer tú |
| 12 | [El panel web](docs/12-dashboard.md) | `dashboard`: todo lo anterior sin consolas |

## Puertos

| Puerto | Servicio |
|---|---|
| 9092 | Kafka (entorno de 1 broker) |
| 19092, 29092, 39092 | Kafka (clúster de 3 brokers) |
| 8080 | Kafbat UI |
| 8090 | dashboard (panel web del proyecto) |
| 8091 | order-service |
| 8092 | inventory-service |
| 8093 | analytics-service |

## Versiones

Spring Boot 4.1.1, Spring for Apache Kafka 4.1.1, cliente Kafka y Kafka Streams 4.2.1 (los que gestiona Spring Boot),
broker `apache/kafka:4.3.1`, Java 21. JSON con Jackson 3 (`JacksonJsonSerializer` / `JacksonJsonDeserializer`).
