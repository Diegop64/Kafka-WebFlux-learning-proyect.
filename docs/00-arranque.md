# 00 · Arranque y herramientas

> **Teoría:** [Cómo usar la guía y mapa del proyecto](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#tu-proyecto) (guía web *Java concurrente, Reactor y Kafka*).

## Requisitos

- **JDK 21** (no basta con un JRE): `winget install Microsoft.OpenJDK.21` y comprueba con `java -version`.
- **Docker Desktop** arrancado.
- Maven **no** hace falta: cada módulo y la raíz traen Maven Wrapper (`mvnw.cmd`).
- IntelliJ IDEA recomendado: abre `G:\Kafka\pom.xml` como proyecto y verás los cinco módulos juntos.

## 1. Levantar Kafka

```powershell
cd G:\Kafka
docker compose up -d
docker compose ps        # kafka debe aparecer como "healthy"
```

Abre **Kafbat UI** en http://localhost:8080: topics, mensajes, grupos de consumidores y su lag.

> Si venías de la versión anterior del proyecto: el broker ha cambiado de `latest` a `4.3.1` y la UI de
> `provectuslabs/kafka-ui` a `ghcr.io/kafbat/kafka-ui`. Docker recreará los contenedores y, como el
> compose no usa volúmenes, empezarás con Kafka vacío. Los servicios vuelven a crear sus topics al arrancar.

## 2. Arrancar los servicios

Una terminal por servicio (o desde IntelliJ, ejecutando cada clase `*Application`):

```powershell
cd G:\Kafka\order-service;     .\mvnw.cmd spring-boot:run
cd G:\Kafka\inventory-service; .\mvnw.cmd spring-boot:run
cd G:\Kafka\analytics-service; .\mvnw.cmd spring-boot:run
cd G:\Kafka\dashboard;         .\mvnw.cmd spring-boot:run
```

Abre el **panel** en http://localhost:8090: arriba verás cuatro indicadores (order, inventory, analytics, kafka)
que deben estar en verde. Desde ahí puedes hacer todo sin consolas (ver [docs/12](12-dashboard.md)).

El orden da igual: cada servicio declara los topics que necesita (beans `NewTopic`) y Spring los crea si no existen.

Comprobación rápida:

```powershell
curl.exe -X POST "http://localhost:8091/api/orders/random?count=300&products=5"
curl.exe http://localhost:8092/api/inventory
curl.exe http://localhost:8093/api/analytics/units-sold
```

## 3. Laboratorios de consola (`kafka-labs`)

```powershell
cd G:\Kafka\kafka-labs
.\mvnw.cmd -q compile exec:java                               # lista de laboratorios
.\mvnw.cmd -q compile exec:java "-Dexec.args=01-topics"       # empieza siempre por este: crea los topics
```

En IntelliJ: ejecuta `com.example.labs.Labs` y pon los argumentos (por ejemplo `02-producer`) en la configuración.

## 4. Tests

```powershell
cd G:\Kafka
.\mvnw.cmd test
```

No necesitan Docker: arrancan un **broker Kafka real embebido** (modo KRaft, dentro del proceso de test).
Los de Kafka Streams usan `TopologyTestDriver` y ni siquiera necesitan broker. La primera vez Maven descargará
el plugin de tests (surefire).

| Módulo | Tests | Qué comprueban |
|---|---|---|
| order-service | 3 | Clave y cabeceras del evento, validación 400, reparto por particiones |
| inventory-service | 5 | Flujo feliz + topic compactado, mensaje venenoso, error de negocio, duplicado, reintentos |
| analytics-service | 6 | Agregados, ventanas, periodo de gracia, join, alertas, consulta interactiva por HTTP |
| dashboard | 6 | Interfaz servida, topics y mensajes vía API Admin, 503 si un servicio está parado, salud, reenvío SSE |
| kafka-labs | 13 | Las 4 topologías y los labs de productor, consumidor, lag, semánticas, transacciones y compactación |

## Empezar de cero

El proyecto no tiene base de datos: el estado está en Kafka, en la memoria de los servicios y en la carpeta local de
Kafka Streams. Para borrarlo todo:

```powershell
# 1. Para los cuatro servicios (Ctrl+C en cada terminal).
# 2. Kafka vacío: el compose no usa volúmenes, así que al borrar el contenedor se van topics, mensajes y offsets.
cd G:\Kafka
docker compose down
docker compose up -d
# 3. Estado local de Kafka Streams (si no, analytics-service arranca con datos de un Kafka que ya no existe).
Remove-Item -Recurse -Force "$env:TEMP\kafka-streams" -ErrorAction SilentlyContinue
# 4. Arranca otra vez los servicios: recrean sus topics y el inventario vuelve a stock 100.
```

Con el clúster de 3 brokers, el paso 2 es `docker compose -f docker-compose.cluster.yml down` (y `up -d`).

## Problemas frecuentes

| Síntoma | Causa y solución |
|---|---|
| `Connection to node -1 (localhost/127.0.0.1:9092) could not be established` | Kafka no está arrancado o aún no está "healthy": `docker compose ps`. |
| `failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine` | Docker Desktop no está abierto. Ábrelo, espera a que diga *Engine running* y repite `docker compose up -d`. |
| En el panel un indicador está en rojo | Ese servicio no está arrancado (o Kafka no lo está). Las pestañas que dependen de él muestran el motivo. |
| El puerto 8080 está ocupado | Cambia `"8080:8080"` por `"8081:8080"` en el compose y abre http://localhost:8081. |
| analytics-service responde 503 en `/api/analytics/...` | Kafka Streams está arrancando o rebalanceando. Espera unos segundos. |
| `initTransactions()` se queda colgado hasta un timeout | El broker no puede crear `__transaction_state` (le faltan réplicas). Ver docs/04. |
