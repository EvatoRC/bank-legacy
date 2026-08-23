# Banco XYZ - Migración de procesos batch legacy con Spring Batch

Desarrollo Backend III (PBY2203) - Experiencia 1, Semanas 1 y 2
Semana 1: "Analizando la arquitectura batch para procesar datos"
Semana 2: "Configurando jobs y steps en Spring Batch" (escalado, procesamiento paralelo
y políticas de finalización/re-ejecución)

> Este README describe el proyecto completo (Semana 1 + Semana 2). La sección
> ["Novedades de la Semana 2"](#novedades-de-la-semana-2-escalado-y-procesamiento-paralelo)
> resume específicamente lo que se agregó esta semana. Para las capturas de ejecución
> exigidas como evidencia, ver `EVIDENCIA_DE_EJECUCION.md`.

---

## De qué se trata esto

El desafío parte de un banco ficticio, Banco XYZ, que todavía procesa todo con archivos
CSV heredados de un sistema viejo. Son tres procesos: el reporte de transacciones
diarias, el cálculo de intereses mensuales y la generación de estados de cuenta anuales.
El detalle es que esos CSV vienen con la típica mugre de datos legacy: fechas escritas
de dos formas distintas, montos en cero o negativos, campos vacíos, filas duplicadas,
edades que no tienen sentido, etc.

Lo que hicimos fue tomar esos tres procesos y reescribirlos como Jobs de Spring Batch,
que es justo el tema de la semana. La idea no era solo "que lea el CSV y lo guarde", sino
que cada proceso:

- lea el archivo sin caerse apenas encuentra un dato raro,
- valide y corrija con un `ItemProcessor` lo que se pueda corregir (por ejemplo el
  formato de la fecha),
- deje separado lo que se guardó bien de lo que quedó marcado como anomalía o como error
  de lectura, y
- al final arme un resumen del proceso, como haría cualquier reporte del banco.

## Qué de la guía cubrimos

- **IL1:** armar la arquitectura de Spring Batch para migrar un sistema legacy (lo de más
  abajo, la parte de cómo está armado cada Job).
- **IL2:** ejecutar Jobs y Steps que transforman la entrada (los CSV) y generan una salida
  procesada (las tablas en Postgres más los resúmenes), incluyendo el manejo de errores
  con las políticas de skip y retry.
- **IL3 (Semana 2):** escalado, procesamiento paralelo (3 hilos, chunk de 5) y políticas
  de finalización/re-ejecución para que el sistema sea resiliente y estable con volúmenes
  grandes de datos. Ver la sección dedicada más abajo.

## Estructura del proyecto

```
bank-legacy-batch/
├── docker-compose.yml           -> levanta el Postgres para correr todo local
├── pom.xml
├── src/main/java/cl/duocuc/bancoxyz/batch/
│   ├── BankLegacyBatchApplication.java
│   ├── common/
│   │   ├── exception/DataValidationException.java   -> la tiramos cuando un dato no se puede salvar
│   │   ├── listener/JobLoggingListener.java          -> imprime el resumen de cada corrida
│   │   ├── listener/PerformanceStepListener.java     -> [S2] logs de rendimiento (duración/throughput/memoria)
│   │   ├── config/BatchThreadingConfig.java          -> [S2] TaskExecutor de 3 hilos, compartido
│   │   ├── policy/DatosInconsistentesSkipPolicy.java -> [S2] política de skip personalizada
│   │   └── decider/CalidadDatosDecider.java          -> [S2] control de finalización, en los 3 Jobs
│   ├── transacciones/        -> Job 1: transacciones diarias
│   ├── intereses/             -> Job 2: intereses mensuales
│   └── cuentasanuales/        -> Job 3: estados de cuenta anuales
├── src/main/resources/
│   ├── application.yml         -> config por defecto, apunta a Postgres (incluye params S2)
│   ├── application-h2.yml      -> perfil alternativo por si alguien no quiere usar Docker
│   ├── schema.sql              -> las tablas, se crean solas al levantar la app
│   └── data/                   -> los CSV originales del desafío
├── src/test/java/...           -> tests del processor de transacciones y de la skip policy
├── README.md                   -> este archivo
└── EVIDENCIA_DE_EJECUCION.md   -> [S2] guía para levantar el capturas/consola por cada Job
```

Cada uno de los tres paquetes (`transacciones`, `intereses`, `cuentasanuales`) tiene su
propio `JobConfig` con su reader, su processor y su writer. No compartimos processors
entre Jobs porque cada CSV tiene sus propias reglas de validación, y forzar una interfaz
genérica solo por "no repetir código" no nos pareció que valiera la pena: al final son
tres problemas de negocio distintos aunque se parezcan en la forma.

## Cómo está armado cada Job

La estructura general es simple: un `JobLauncher` que lanza cualquiera de los tres Jobs, y
cada Job tiene dos Steps.

```
JobLauncher
   ├── jobReporteTransaccionesDiarias
   ├── jobCalculoInteresesMensuales
   └── jobGeneracionEstadosCuentaAnuales

Cada Job:
   Step 1 (chunk):   ItemReader (CSV) -> ItemProcessor (valida/transforma) -> ItemWriter (Postgres)
   Step 2 (tasklet): arma el resumen y lo deja en consola y en una tabla
```

Los tres Jobs usan el mismo `JobRepository`/`JobLauncher` que Spring Boot autoconfigura,
que van guardando cada corrida en las tablas propias de Spring Batch (`BATCH_JOB_EXECUTION`,
`BATCH_STEP_EXECUTION`, etc.). Eso es lo que después nos deja ver el historial de
ejecuciones en la base.

Para que se entienda con un ejemplo, así funciona el Job de transacciones:

- El `ItemReader` (un `FlatFileItemReader`) lee `transacciones.csv` línea por línea y lo
  mapea a un objeto `TransaccionRaw` donde todo son Strings a propósito. La idea es que el
  reader nunca reviente por un dato mal formado; esa decisión se toma después, en el
  processor.
- El `TransaccionItemProcessor` intenta parsear la fecha (probando primero `yyyy-MM-dd` y
  si no, `yyyy/MM/dd`) y el monto. Si algo de eso no se puede interpretar, tira una
  `DataValidationException`. Si el monto es negativo o cero, o el tipo no es
  "debito"/"credito", igual lo deja pasar pero marcado como anomalía: ese dato sí se pudo
  leer, solo que es raro, y perderlo no tenía sentido, mejor que quede para auditoría.
- También filtra duplicados ahí mismo: si dos filas tienen la misma fecha, monto y tipo,
  la segunda se descarta devolviendo `null` (Spring Batch la cuenta como "filtrada", no
  como error).
- El `ItemWriter` usa un `ClassifierCompositeItemWriter` para mandar cada fila a la tabla
  que corresponde: `transaccion` si viene limpia, `transaccion_anomalia` si quedó marcada.

El de intereses y el de cuentas anuales siguen la misma lógica, cambiando las reglas según
lo que pide cada CSV (edad, saldo y tipo de cuenta para intereses; fecha y descripción para
cuentas anuales).

## Reintentos y omisión de errores

Esto era parte de lo que pedía la guía, así que lo dejamos explícito en la config de cada
Step:

- **Skip (omisión):** con `faultTolerant().skipPolicy(new DatosInconsistentesSkipPolicy(skipLimit))`.
  Si una fila viene tan mal que no se puede ni parsear (fecha imposible, monto que no es
  número, edad fuera de rango, saldo vacío, tipo desconocido), el Step la omite y sigue
  con las demás en vez de tirar todo el Job abajo. El `SkipListener` de cada Job deja el
  detalle guardado para que no se pierda en el aire: en el Job 1 va a `transaccion_error_lectura`
  y en el Job 3 a `cuenta_anual_error_lectura`. El Job 2 no tiene una tabla de error de
  lectura aparte, así que ahí esos registros quedan en `interes_anomalia` con su motivo.
- **Retry:** los 3 Jobs traen una `SimpleRetryPolicy` con `TransientDataAccessException` +
  `ExponentialBackOffPolicy`, pensada para errores transitorios de infraestructura (ej. la
  conexión a la base se cae un instante mientras el `JdbcBatchItemWriter` escribe), no para
  errores de datos. Reintentar un dato mal escrito no lo arregla, así que para eso va skip
  y no retry.
- **Anomalía distinta de error:** separamos "esto no se pudo leer" de "esto se leyó bien
  pero es raro" (monto en cero, tipo desconocido). Lo segundo no se descarta, se guarda en
  una tabla aparte (`*_anomalia`), porque perder un dato válido solo por sospechoso no era
  la idea, mejor dejarlo trazado.
- **Duplicados:** se detectan por clave de negocio (no solo por `id`, porque el legacy
  puede repetir una misma operación con distinto correlativo) y se filtran en el processor
  devolviendo `null`. Spring Batch los excluye del writer y los cuenta en `filterCount`.

## Novedades de la Semana 2: escalado y procesamiento paralelo

En la Semana 1 los tres Jobs corrían 100% secuencial. Esta semana se agregó lo que pedía
la guía "Configurando jobs y steps en Spring Batch": multithreading, políticas de skip/retry
más rigurosas y control de finalización.

### 1. TaskExecutor: 3 hilos, chunk de 5

`BatchThreadingConfig` define un único `ThreadPoolTaskExecutor` compartido por los tres
Jobs, con `corePoolSize = maxPoolSize = 3` (fijo, no elástico, porque el requisito pide
"3 hilos", no un rango) y `queueCapacity = 10`. Cada Step de procesamiento
(`stepProcesarTransacciones`, `stepCalcularIntereses`, `stepProcesarCuentasAnuales`) lo usa
vía `.taskExecutor(batchTaskExecutor)`, manteniendo el chunk en 5 (`app.batch.chunk-size`).
Con eso, en vez de leer-procesar-escribir un chunk a la vez, hasta 3 chunks de 5 registros
se procesan en simultáneo.

**Esto rompe dos cosas si no se arreglan aparte, y se arreglaron:**

- `FlatFileItemReader` no es thread-safe. Se envuelve en `SynchronizedItemStreamReader`
  (un bean nuevo por Job: `*ItemReaderSincronizado`) para que la lectura línea a línea del
  CSV quede serializada aunque el resto del chunk se procese en paralelo.
- Los tres `ItemProcessor` guardan un `Set` de duplicados como estado de instancia. Con
  `@StepScope` esa instancia es única por ejecución del Step y la comparten los 3 hilos, así
  que un `HashSet` normal se corrompe con escritura concurrente. Se cambió a
  `ConcurrentHashMap.newKeySet()` en los tres.

### 2. Política de skip personalizada

`DatosInconsistentesSkipPolicy` (en `common/policy/`) reemplaza los `.skip(Clase.class)`
encadenados de la Semana 1. En vez de solo listar clases, decide explícitamente: los
errores de **dato** (`DataValidationException`, `FlatFileParseException`) se omiten hasta
el límite configurado; cualquier otra excepción (un bug real, por ejemplo) **no se omite**
y hace fallar el Step. Tiene su propio test unitario en
`common/policy/DatosInconsistentesSkipPolicyTest.java`.

### 3. Control de finalización (JobExecutionDecider)

Se agregó `CalidadDatosDecider`, aplicado en los **tres Jobs**. Después del Step de
procesamiento de cada uno (`stepProcesarTransacciones`, `stepCalcularIntereses`,
`stepProcesarCuentasAnuales`), el Job no va directo al resumen: el decider revisa qué
proporción del `skip-limit` se usó. Si superó el umbral (`app.batch.umbral-alerta-calidad`,
30% por defecto), el flujo pasa primero por un Step de alerta propio de cada Job
(`stepAlertaCalidadTransacciones` / `stepAlertaCalidadIntereses` / `stepAlertaCalidadCuentasAnuales`,
que deja un log de advertencia) antes de seguir al resumen; si no, va directo. Ver la sección
["Continuación: decider en los 3 Jobs..."](#continuación-decider-en-los-3-jobs-logs-de-rendimiento-y-tuning-de-conexiones)
más abajo para el detalle de esta extensión.

### 4. Re-ejecución (restart)

No se agregó código nuevo para esto: viene gratis con `JobRepository`, que persiste el
estado de cada `JobExecution`. Si un Job falla (por ejemplo, se supera el `skip-limit`), se
puede relanzar con los mismos `JobParameters` (sin `RunIdIncrementer`, o vía `JobOperator.restart(id)`)
y Spring Batch retoma desde el último Step no completado. La forma de demostrar esto en la
práctica está detallada en `EVIDENCIA_DE_EJECUCION.md`.

### 5. Parámetros nuevos en `application.yml`

```yaml
app:
  batch:
    thread-pool-size: 3          # hilos del TaskExecutor
    thread-queue-capacity: 10    # cola de chunks esperando hilo libre
    umbral-alerta-calidad: 0.3   # % del skip-limit que dispara el Step de alerta (los 3 Jobs)
```

Y en `spring.datasource.hikari` (pool de conexiones dimensionado para los 3 hilos, ver
sección de continuación más abajo):

```yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 6
      minimum-idle: 3
```

### Continuación: decider en los 3 Jobs, logs de rendimiento y tuning de conexiones

Revisando la pauta de evaluación formativa completa, tres criterios quedaban cubiertos solo
parcialmente y se cerraron en esta iteración:

**1. `CalidadDatosDecider` ahora corre en los 3 Jobs, no solo en el de transacciones.**
`InteresJobConfig` y `CuentaAnualJobConfig` incorporan el mismo patrón que ya existía en
`TransaccionJobConfig`: después del Step de procesamiento (`stepCalcularIntereses` /
`stepProcesarCuentasAnuales`), el flujo pasa por el decider y, si la proporción de registros
omitidos supera `app.batch.umbral-alerta-calidad`, se desvía por un Step de alerta
(`stepAlertaCalidadIntereses` / `stepAlertaCalidadCuentasAnuales`) antes de seguir al resumen.
Así el criterio "Implementa políticas de finalización y re-ejecución" queda demostrado en el
sistema completo, no solo en un Job de ejemplo.

**2. `PerformanceStepListener` (nuevo, en `common/listener/`).** Se agregó a los tres Steps de
procesamiento (los que corren en paralelo con `batchTaskExecutor`). Mide, por cada Step:
duración en milisegundos, throughput aproximado (registros leídos por segundo) y memoria de
la JVM usada antes/después. Es la pieza que faltaba para el criterio "Implementa técnicas de
logs para evaluar el rendimiento y ajustar configuraciones": antes solo teníamos logs de
negocio (`JobLoggingListener`, resúmenes), no de rendimiento del sistema en sí. Tiene su
propio test (`PerformanceStepListenerTest`).

**3. Tuning del pool de conexiones JDBC (`application.yml`).** Con 3 hilos escribiendo en
paralelo, cada uno puede necesitar su propia conexión al confirmar un chunk. Se configuró
explícitamente `spring.datasource.hikari` con `maximum-pool-size: 6` (3 hilos + margen para
los tasklets de resumen/limpieza que corren fuera del pool paralelo) y `minimum-idle: 3`, en
vez de dejar el valor por defecto de HikariCP (10) sin justificación. Esto es lo que pide el
criterio "Optimiza los recursos del sistema configurando parámetros para evitar problemas de
rendimiento": un pool de conexiones mal dimensionado (muy chico) haría que los hilos se
turnen esperando conexión libre, y muy grande gastaría recursos de Postgres sin necesidad.

Si se necesita ajustar el uso de memoria de la JVM completa (no solo el pool de conexiones),
se puede acotar el heap al lanzar el jar, por ejemplo:

```bash
java -Xms256m -Xmx512m -jar target/bank-legacy-batch.jar --spring.batch.job.name=jobReporteTransaccionesDiarias
```

Con `chunk-size=5` y 3 hilos, el volumen de datos en memoria simultáneamente es pequeño
(máximo 15 registros "en vuelo"), así que 512 MB de heap es más que suficiente incluso para
un CSV bastante más grande que los de prueba; el límite ayuda a detectar temprano si algún
cambio futuro (por ejemplo, cargar todo el archivo a memoria en vez de leerlo por streaming)
rompe ese supuesto.

## Cómo correrlo

Necesitas JDK 17+, Maven y Docker (o el perfil `h2` si no quieres usar Docker).

### Con PostgreSQL (como lo probamos nosotros)

```bash
docker compose up -d
mvn clean package -DskipTests

java -jar target/bank-legacy-batch.jar --spring.batch.job.name=jobReporteTransaccionesDiarias
java -jar target/bank-legacy-batch.jar --spring.batch.job.name=jobCalculoInteresesMensuales
java -jar target/bank-legacy-batch.jar --spring.batch.job.name=jobGeneracionEstadosCuentaAnuales
```

Cada `java -jar` corre un solo Job (el que le pases en `--spring.batch.job.name`) y termina
el proceso solo. Se pueden volver a correr las veces que quieran: cada Job limpia sus
propias tablas de negocio antes de reprocesar el CSV, así que no hay problema de filas
duplicadas ni de choque con la primary key si se ejecuta más de una vez sobre la misma base.

### Sin Docker (perfil H2)

```bash
mvn clean package -DskipTests
java -jar target/bank-legacy-batch.jar --spring.profiles.active=h2 --spring.batch.job.name=jobReporteTransaccionesDiarias
```

Esto guarda los datos en un archivo local (`data/banco_xyz.mv.db`). Lo dejamos como plan B
por si a alguien se le complica levantar el contenedor de Postgres, pero lo que usamos
nosotros para probar fue la opción con Docker.

### Revisar resultados en la base

```sql
-- Job 1
SELECT * FROM transaccion;
SELECT * FROM transaccion_anomalia;
SELECT * FROM resumen_transaccion_diaria;

-- Job 2
SELECT * FROM cuenta_interes;
SELECT * FROM interes_anomalia;

-- Job 3
SELECT * FROM cuenta_anual_detalle;
SELECT * FROM cuenta_anual_anomalia;
SELECT * FROM cuenta_anual_resumen;
```

### Tests

```bash
mvn test
```

Hay tests para el processor de transacciones (normalización de fecha, detección de
duplicados y de anomalías, y que tire la excepción cuando corresponde) y para la política de
skip personalizada (`DatosInconsistentesSkipPolicyTest`). Nos hubiera gustado cubrir los
otros dos processors también, pero con el tiempo que teníamos priorizamos que los tres Jobs
funcionaran bien de punta a punta.

## Decisiones que tomamos

- **Spring Boot 3.3 + Spring Batch 5**, usando la forma nueva de configurar Jobs y Steps
  (inyectando `JobRepository` y `PlatformTransactionManager` directo, sin los
  `JobBuilderFactory`/`StepBuilderFactory` que ya están deprecados).
- **PostgreSQL** como base, porque era una de las tres opciones del enunciado y es la que
  más hemos usado en el ramo. Dejamos H2 solo de respaldo.
- **Procesamiento por chunks** (de a 5 filas) en vez de leer todo el archivo a memoria,
  pensando en que si el CSV fuera mucho más grande esto no tendría que cambiar.
- **Tablas separadas para válidos / anómalos / errores de lectura**, en vez de un solo log
  de texto. Así queda más claro para quien tenga que auditar: puede consultar directo en
  SQL qué pasó con cada fila, sin andar buscando en logs.
- **Un Job por proceso de negocio**, tal como pedía el enunciado, cada uno con su Step de
  carga y su Step de resumen. Así se podrían programar por separado más adelante (con un
  cron, por ejemplo) sin que dependan uno del otro.
- **Jobs re-ejecutables:** cada Job limpia sus tablas de negocio antes de volver a procesar
  el CSV, para poder correrlo varias veces sin que reviente por llave duplicada. Eso lo
  dejamos en un Step de limpieza propio, separado del resto de la config.

## De dónde salieron los datos

Los CSV que usamos (`src/main/resources/data/`) son los del repositorio `bank_legacy_data`
que se entregó para el desafío (https://github.com/KariVillagran/bank_legacy_data), carpeta
`data/semana_1`, sin modificarlos. El README de ese repositorio explica que los datos traen
a propósito los problemas típicos de un legacy: montos negativos o cero, fechas en dos
formatos distintos, campos vacíos, filas duplicadas y valores fuera de rango, que es justo
lo que este proyecto está pensado para detectar y manejar.

### Sobre las tasas de interés

Ni el enunciado ni los datos dicen qué tasa de interés usar en el Job 2, así que tuvimos
que definir algo nosotros. Quedaron así (mensuales, según el tipo de cuenta):

| Tipo de cuenta | Tasa mensual |
|---|---|
| ahorro | 1,5% |
| préstamo | 2,0% |
| hipoteca | 2,5% |

Son un supuesto razonable para poder mostrar el cálculo funcionando. Están parametrizadas
en `InteresItemProcessor`, así que si el profe da otros valores oficiales es cambiar una
línea.