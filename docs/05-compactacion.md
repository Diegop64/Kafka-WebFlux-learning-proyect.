# 05 · Compactación y tombstones

> **Teoría:** [08 · Apache Kafka (8.1, retención y compactación)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka) · [09 · Kafka Streams (KTable)](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka-streams) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> - **Kafka → Topics**: `inventory-changes` y `lab-prices` aparecen con limpieza `compact`; `orders`, con `delete`.
> - **Mensajes** con `lab-prices` (pide 200): los tombstones salen como *null (tombstone)*. Tras la compactación
>   verás muchos menos mensajes y **huecos** en los offsets: los valores antiguos de cada clave han desaparecido.
> - Ojo: la columna **Offsets** de la pestaña Kafka es *último offset − primer offset*. La compactación borra mensajes
>   de en medio pero no mueve esos extremos, así que ese número **no baja**. Para ver el efecto usa el visor.

## Conceptos

- `cleanup.policy=delete` (por defecto): se borran segmentos completos por antigüedad (`retention.ms`) o tamaño.
- `cleanup.policy=compact`: el *log cleaner* elimina valores antiguos de cada clave y conserva **al menos el último**.
  El topic funciona como una tabla "estado actual por clave" que cualquiera puede reconstruir leyéndolo entero.
- **Tombstone**: mensaje con valor `null`. Indica "esta clave ya no existe". Se conserva `delete.retention.ms`
  (para que los consumidores lo vean) y luego también desaparece.
- La compactación es **asíncrona** y **nunca** toca el segmento activo (el que se está escribiendo). Por eso, en un
  topic con el `segment.ms` por defecto (7 días) no verías nada en una sesión de estudio.

## En el proyecto

- `inventory-changes` (inventory-service, `config/KafkaConfig.java`): clave = producto, valor = stock actual.
  Configurado con `segment.ms=60000` y `min.cleanable.dirty.ratio=0.01` para que se compacte en pocos minutos.
- analytics-service lo lee como **KTable** (`builder.table(...)`): exactamente para esto existen los topics compactados.

## Laboratorio 08

```powershell
.\mvnw.cmd -q compile exec:java "-Dexec.args=08-compaction"        # escribe y reconstruye el estado
.\mvnw.cmd -q compile exec:java "-Dexec.args=08-compaction wait"   # además espera ~90 s a la compactación
```

Escribe 50 precios para cada uno de 3 productos y un tombstone para `p-3`. Observa:

- Antes: más de 150 mensajes en el topic. Estado reconstruido: `p-1` y `p-2` con su último precio; `p-3` no aparece.
- Después de compactar: muchos menos mensajes y **el mismo estado**.

También lo verás en Kafbat UI: abre `lab-prices` y mira cómo baja el número de mensajes.

## Experimentos

1. Lanza 3.000 pedidos y mira `inventory-changes` en el visor de **Mensajes** (200 últimos): muchos mensajes por
   producto. Espera unos minutos y vuelve a mirar: quedan pocos por clave.
2. ¿Qué pasaría si un consumidor nuevo leyera `inventory-changes` desde el principio sin compactación y con retención de 7 días?

## Para la entrevista

- "¿Para qué usarías un topic compactado?" → Estado actual por clave: catálogos, configuración, perfiles, el changelog
  de un state store de Kafka Streams, o un snapshot para arrancar consumidores nuevos.
- "¿Garantiza la compactación que solo hay un mensaje por clave?" → No: garantiza que al menos el último sobrevive;
  puede haber duplicados en segmentos aún no compactados.
