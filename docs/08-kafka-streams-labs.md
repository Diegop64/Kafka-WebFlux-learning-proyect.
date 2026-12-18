# 08 · Kafka Streams: laboratorios

> **Teoría:** [09 · Kafka Streams](https://claude.ai/artifact/JNvyDgizmvzTFYaRLPtU5v#kafka-streams) (guía web *Java concurrente, Reactor y Kafka*).

> **En el panel** (http://localhost:8090, ver [docs/12](12-dashboard.md))
>
> - **Kafka → Topics**: mientras corre el lab 11 aparecen los topics internos de la aplicación de Streams
>   (`...-repartition` y `...-changelog`). Así ves la repartición sin leer el `describe()`.
> - **Kafka → Grupos**: la aplicación de Streams es un grupo de consumidores más (su `application.id`), con su lag.
> - **Mensajes**: lee las salidas (`lab-orders-big`, `lab-revenue-1m-final`, `lab-orders-paid`…) sin consola.
> - La pestaña **Topología** es la de analytics-service (docs/09), no la de estos labs.

## Conceptos

- **Kafka Streams es una librería**, no un clúster: se ejecuta dentro de tu aplicación. Escalas arrancando más instancias.
- **Topología**: el plano del procesamiento (fuentes, transformaciones, sumideros). Se divide en **tareas**, una por
  partición de entrada.
- **KStream**: hechos independientes. **KTable**: último valor por clave. **GlobalKTable**: copia completa en cada instancia.
- **State store**: estado local (RocksDB por defecto), respaldado en un **changelog topic** compactado.
- **Repartición**: si cambias la clave y después agrupas o haces un join, Streams escribe todo en un topic interno
  `...-repartition` con la clave nueva y lo vuelve a leer.

## Las cuatro topologías

Código en `kafka-labs/src/main/java/com/example/labs/streams/`. Cada una está probada en `TopologiesTest.java`:
**lee los tests como ejemplos ejecutables**.

| Topología | Enseña | Salidas |
|---|---|---|
| `StatelessTopology` | `filter`, `mapValues`, `split`/`branch` | `lab-orders-big`, `lab-orders-normal` |
| `StatefulTopology` | `count`, `aggregate`, KTable, store consultable, `groupByKey` frente a `groupBy` (repartición) | `lab-orders-per-customer`, `lab-revenue-per-product` |
| `WindowedTopology` | Tumbling + gracia + `suppress` (solo el resultado final), hopping, session (y sus `null` al fusionar) | `lab-revenue-1m-final`, `lab-orders-5m-hopping`, `lab-customer-sessions` |
| `JoinsTopology` | `selectKey` + repartición, KStream-KTable, KStream-KStream con ventana | `lab-orders-enriched`, `lab-orders-paid` |

## Ejecutarlas contra Kafka

```powershell
cd G:\Kafka\kafka-labs
.\mvnw.cmd -q compile exec:java "-Dexec.args=01-topics"            # una vez
.\mvnw.cmd -q compile exec:java "-Dexec.args=10-generator 5 600"   # terminal 1: 5 pedidos/s durante 10 min
.\mvnw.cmd -q compile exec:java "-Dexec.args=11-streams joins"     # terminal 2: stateless | stateful | windows | joins
```

Al arrancar se imprime `topology.describe()`: busca las sub-topologías, los topics `-repartition` y los stores.
Mira las salidas en el visor de **Mensajes** del panel o en Kafbat UI. El generador paga el 80 % de los pedidos entre 1 y 5 s después: el 20 % sin pago no
sale nunca en `lab-orders-paid`.

## Sin broker: TopologyTestDriver

```powershell
cd G:\Kafka\kafka-labs
.\mvnw.cmd test "-Dtest=TopologiesTest"
```

En milisegundos y controlando el reloj. Por ejemplo, el test de `suppress` comprueba que la ventana 10:00–10:01 **no**
emite nada con eventos a las 10:00:10 y 10:00:40, y que emite un único resultado cuando llega un evento a las
10:01:35 (fin de la ventana + 30 s de gracia).

## Experimentos

1. En `StatefulTopology`, cambia `groupBy(... productId)` por `groupByKey()` y compara `topology.describe()`: desaparece
   la repartición (y el resultado deja de ser por producto).
2. En `WindowedTopology`, quita `suppress`: ¿cuántos eventos salen por ventana ahora?
3. En `JoinsTopology`, cambia `join` por `leftJoin` en el join con productos: ¿qué sale para un producto desconocido?
4. Añade un test que envíe un pago 6 minutos después del pedido: no debe emparejarse.

## Para la entrevista

- "¿Cuándo hay repartición y por qué importa?" → Al agrupar o hacer join tras cambiar la clave. Duplica el tráfico;
  se evita produciendo los eventos ya con la clave adecuada y usando `mapValues` en vez de `map`.
- "¿Qué es el periodo de gracia?" → Cuánto tiempo después de cerrarse una ventana se aceptan eventos tardíos (según el
  tiempo del evento). Más gracia: más completitud, más latencia del resultado final y más estado.
