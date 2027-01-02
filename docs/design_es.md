# Diseño del modelo de datos — Madrid Real Estate Lakehouse

> Decisiones de modelado, identidad, calidad de datos y arquitectura del proyecto, tomadas tras el profiling del dataset fuente.
> Fuente: CSV de Kaggle (21.742 anuncios inmobiliarios de Madrid, estilo Idealista, 58 columnas).
> Lo que está diseñado pero todavía no construido se marca como *previsto*.

---

## 1. Entidades y regla de identidad

### 1.1 Propiedad frente a anuncio

El dataset no distingue entre el inmueble físico y su anuncio. Se modelan como entidades separadas:

- **Anuncio** (*listing*): cada fila del CSV y cada anuncio nuevo que emite el simulador. Entidad natural de la fuente.
- **Propiedad** (*property*): el inmueble físico. Entidad derivada: no existe en la fuente; se deduce agrupando
  los anuncios que describen el mismo inmueble (§1.2).

Una propiedad puede tener N anuncios (republicaciones, obra nueva con varias unidades, venta y alquiler simultáneos).

Los anuncios de una misma propiedad **no se fusionan ni se corrigen entre sí**: cada uno conserva su propio
precio e historia, como en el portal real. Las métricas eligen el grain: por anuncio, `COUNT(*)`;
por inmueble, `COUNT(DISTINCT property_key)`.

### 1.2 Regla de identidad de la propiedad (clave derivada por hash)

La fuente no tiene clave natural de la propiedad: el `id` identifica la fila, no el inmueble, y el profiling
mostró que ninguna combinación de columnas físicas es única. Por eso la identidad se **define por convención**:

```
property_key := sha2( concat_ws('|',
                    n(neighborhood_id),
                    n(street_name), n(street_number),
                    n(floor),
                    n(sq_mt_built), n(n_rooms), n(n_bathrooms),
                    n(house_type_id)
                 ), 256 )

n(x) := COALESCE( lower(trim(CAST(x AS STRING))), 'NA' )
```

En la carga inicial, 21.616 anuncios válidos corresponden a 20.129 propiedades distintas.

**Dónde se calcula: solo en silver**, a partir de los atributos físicos de cada anuncio (filas de la carga
inicial y eventos `listing_published`), con una única función compartida. El simulador no la emite: es una identidad
derivada del warehouse que el sistema fuente no conoce. Los eventos sin atributos físicos (`price_changed`,
`listing_withdrawn`, `property_updated`) se enlazan con su propiedad a través de `listing_id`.

**Por qué cada paso de la normalización:**
- **`COALESCE(..., 'NA')` en cada posición**: `concat_ws` *salta* los NULL, lo que desplaza los valores y provoca
  colisiones entre propiedades distintas. Ejemplo: (calle mayor, número 3, planta NULL) y (calle mayor, número NULL, planta 3)
  darían ambas `calle mayor|3|...`. Con `'NA'` quedan `calle mayor|3|NA|...` y `calle mayor|NA|3|...`.
  `concat` no es alternativa: un solo NULL convierte toda la cadena en NULL, y `street_number` está vacío en
  ~71% de las filas, así que la mayoría de anuncios se quedarían sin clave.
- **`lower(trim(...))`**: "Calle Mayor " y "calle mayor" son la misma calle.
- **`'NA'` es un token interno del cálculo de la clave. Nunca se escribe como valor en una tabla**:
  en las tablas, "desconocido" es siempre NULL (ver §5).

**Atributos excluidos del hash, y por qué:**
- `sq_mt_useful` (62% NULL y ruidoso: el mismo inmueble aparece con valores distintos).
- `raw_address` (redundante con street_name + street_number, y 25% NULL).
- Atributos mutables (`energy_certificate`, equipamiento): la identidad no puede depender de lo que cambia.

**Limitaciones asumidas:**
- Unidades de obra nueva indistinguibles (misma dirección, misma tipología, sin planta) colapsan en una sola
  propiedad con N anuncios. Caso verificado: Calle Ferenc Puskas, 50 (promoción en El Cañaveral)
  → 10 anuncios, 2 propiedades (una por tipología).
- `street_number` falta en ~71% de las filas y `street_name` en ~27%: para la mayoría de anuncios la identidad
  efectiva es barrio + calle + planta + atributos físicos. Pisos idénticos en la misma calle sin número conocido
  colapsan. La fuente no tiene información para distinguirlos.
- Dos inmuebles realmente idénticos en el mismo edificio y planta colisionarían. Riesgo aceptado.

### 1.3 Identificador del anuncio

Cada fila del CSV es un anuncio, así que su `id` es el **identificador del anuncio** (`listing_id`).
No sirve para identificar la propiedad: el mismo inmueble aparece con varios `id`.
En bronze el CSV conserva el nombre original `id`; silver lo renombra a `listing_id`.
El CSV trae además `id_pisos`, el identificador del dataset original. Silver lo conserva como `source_listing_id`, solo
como linaje; es NULL en los anuncios que crea el simulador.

### 1.4 Identificadores del modelo

| Identificador | Identifica | Origen | Cómo |
|---|---|---|---|
| `event_id` | Un evento concreto (algo que pasó) | El simulador, al crear el evento | UUID obtenido del generador con semilla del día simulado (§6.2) |
| `listing_id` | Un anuncio | El CSV; para anuncios nuevos, el simulador | El `id` del CSV tal cual (entero). Los anuncios nuevos continúan la numeración |
| `property_key` | Un inmueble físico | Silver | Hash de atributos físicos (§1.2) |
| `neighborhood_code` | Un barrio | La fuente, empaquetado dentro de `neighborhood_id` | Se parsea en gold (§3) |
| `date_key` | Un día del calendario | Gold | Entero `yyyymmdd`; `-1` si la fecha es desconocida |

Ejemplo: Calle Ferenc Puskas, 50 → 10 filas = 10 `listing_id` → 2 `property_key`.
Si uno de esos anuncios baja dos veces de precio, genera 2 `event_id`.

---

## 2. Gold: facts y grains declarados

| Tabla | Grain (una fila =) | Tipo | Estado |
|---|---|---|---|
| `fact_price_changes` | un cambio de precio de un anuncio | Transaction | Construida |
| `fact_listings` | el ciclo de vida completo de un anuncio | Accumulating snapshot | *Prevista* |
| `dim_property` | una versión de una propiedad | Dimensión SCD2 | Construida |
| `dim_neighborhood` | un barrio | Dimensión | Construida |
| `dim_date` | un día del calendario | Dimensión | Construida |

**No todo tipo de evento es una tabla.** Un evento con medidas propias, que se analiza cada vez que ocurre, es un
transaction fact (`price_changed`). Un evento que marca un paso en la vida de un anuncio es una fecha en el accumulating
snapshot (`listing_published`, `listing_withdrawn`). Un evento que cambia cómo se describe algo es una versión nueva de una
dimensión (`property_updated`).

**`fact_price_changes`:**
- Registra solo cambios. El primer precio de un anuncio no se duplica como si fuera un cambio.
- Guarda importes (`old_price_eur`, `new_price_eur`, `price_change_eur`), nunca ratios. El porcentaje de cambio se calcula
  al consultar, como `SUM(price_change_eur) / SUM(old_price_eur)`: la media de porcentajes guardados da el mismo peso a
  todos los anuncios, cuesten lo que cuesten.
- `date_key` se calcula a partir de `event_ts`, sin join con `dim_date`. También se conserva `event_ts`, porque hace falta el
  instante exacto para encontrar la versión de la propiedad que era válida en ese momento (§3).
- Un cambio cuyo anuncio no está en silver conserva las claves a NULL y genera un aviso. Si se descartara, los totales de gold y
  silver dejarían de cuadrar sin dejar rastro.

**`fact_listings` (*prevista*):**
- Una fila por anuncio, que se actualiza cuando ocurren sus hitos (publicado, cambio de precio, retirado). Es la única fact que se
  actualiza: su grain es el ciclo de vida, no el evento.
- Los anuncios de la carga inicial tienen una fecha de publicación desconocida: NULL más un flag, nunca una fecha inventada.
- `operation` (sale/rent) es una **degenerate dimension**: una columna en el fact, sin tabla propia.

### 2.1 Convención de nombres en gold

| Elemento | Convención | Ejemplo |
|---|---|---|
| Tablas | `dim_` y `fact_` | `dim_property` |
| Claves que crea el warehouse | `_key` | `property_key`, `date_key` |
| Identificadores que vienen de la fuente | `_id`, `_code` | `listing_id`, `neighborhood_code` |
| Booleanos | `is_`, `has_` | `is_weekend`, `has_lift` |
| Fechas e instantes | `_date`, `_ts` | `full_date`, `event_ts` |
| Medidas | La unidad en el nombre | `new_price_eur`, `avg_price_per_sqm_eur` |

Las columnas que gold toma de la fuente sin cambios conservan su nombre original (`sq_mt_built`, `n_rooms`).

---

## 3. Gold: dimensiones

| Dimensión | Fuente | Cómo se construye |
|---|---|---|
| `dim_property` | Anuncios (carga inicial + publicaciones nuevas) y eventos `property_updated` | SCD2 con AUTO CDC, con el tipo de SCD decidido por atributo (§4) |
| `dim_neighborhood` | **Parseada** de `neighborhood_id` | Materialized view. El string empaqueta código de barrio, nombre, €/m² medio, código de distrito y nombre de distrito. Jerarquía barrio → distrito, aplanada en la misma tabla |
| `dim_date` | Generada | Materialized view en SQL: una fila por día de 2015 a 2035, más un miembro *Unknown* (`date_key = -1`) |

**Cómo guarda su historia `dim_property`:**
- Una vista junta las tres fuentes de estado de la propiedad: el CSV (estado del día 0), las publicaciones nuevas (estado del
  día en que se publican) y los cambios de la propiedad. Los cambios de precio no entran: el precio es del anuncio, no del inmueble.
- **Secuenciación: `event_ts`** (UTC) decide qué versión es posterior. Si dos anuncios de la misma propiedad declaran un estado en el
  mismo instante, que es lo que pasa en toda la carga inicial, manda el `listing_id` mayor, para que el resultado sea siempre el mismo.
- Los eventos `property_updated` solo traen los atributos de estado. El resto llega a NULL y se ignora
  (`ignore_null_updates`) en lugar de pisar valores conocidos.
- Rango de validez: `__START_AT` y `__END_AT`, que genera AUTO CDC. La versión actual tiene `__END_AT IS NULL`.
- Por tanto, una propiedad tiene varias filas: un join del fact solo por `property_key` multiplica las suyas. La consulta necesita
  también el rango de validez, comparado con el `event_ts` del fact, o quedarse solo con la versión actual.

`dim_property` y `fact_price_changes` sacan `neighborhood_code` de la misma función que construye `dim_neighborhood`, así que los códigos
siempre casan.

### Bus matrix

| Proceso de negocio | dim_property | dim_date | dim_neighborhood | operation (DD) |
|---|---|---|---|---|
| Cambiar precio | ✔ | ✔ | ✔ | |
| Ciclo de vida del anuncio (*previsto*) | ✔ | ✔ | ✔ | ✔ |

---

## 4. Clasificación de atributos (pertenencia × mutabilidad)

| Grupo | Columnas | Pertenencia | Mutabilidad | Tratamiento |
|---|---|---|---|---|
| Estructura física | sq_mt_built, n_rooms, n_bathrooms, floor, house_type_id, built_year | Propiedad | Inmutable | dim_property, sin versionado |
| Localización | street_name, street_number, neighborhood_id | Propiedad | Inmutable | dim_property (`neighborhood_id` como `neighborhood_code`) + dim_neighborhood |
| Equipamiento del edificio | has_lift, has_garden, has_pool, has_terrace, has_balcony, has_storage_room, has_green_zones, has_parking | Propiedad | Casi inmutable | dim_property, SCD1 |
| Estado / instalaciones | energy_certificate, is_renewal_needed, has_ac, has_central_heating, has_individual_heating, has_fitted_wardrobes, is_accessible | Propiedad | **Mutable lenta** | dim_property, **SCD2** |
| Oferta | operation, rent_price, buy_price, is_rent_price_known, is_buy_price_known, parking_price, is_parking_included_in_price, is_exact_address_hidden | Anuncio | Mutable (cambio = evento) | Los cambios de precio, en fact_price_changes; el resto, en silver |
| Texto del anuncio | title, subtitle | Anuncio | Mutable | Solo en silver |
| Otros datos del inmueble | sq_mt_useful, sq_mt_allotment, n_floors, is_floor_under, is_exterior, raw_address, is_new_development, orientaciones (×4) | Propiedad | — | Solo en silver: incompletos, redundantes o sin uso todavía en gold |
| Derivada | buy_price_by_area | — | — | Solo en silver. En gold se calcula al consultar (precio / superficie) |
| Identificadores | id, id_pisos | Anuncio | — | `listing_id` y `source_listing_id` (§1.3) |
| Vacías | latitude, longitude, portal, door, rent_price_by_area, are_pets_allowed, is_furnished, is_kitchen_equipped, has_private_parking, has_public_parking | — | 100% NULL | Se conservan en bronze y silver; gold las ignora |

Notas:
- El SCD se decide **por atributo**, no por tabla: dim_property mezcla atributos que abren una versión nueva con otros que se
  corrigen en el sitio.
- Regla de negocio: los atributos que declara el anunciante sobre el estado del inmueble
  (p. ej. is_renewal_needed) se tratan como atributos de la **propiedad** (mutables), no de la oferta.

---

## 5. Calidad de datos

### 5.1 Hallazgos del profiling

| # | Hallazgo | Evidencia | Tratamiento |
|---|---|---|---|
| 1 | Ausencia de precio codificada con **centinelas**, no con NULL | ~2.647 rent_price negativos; también valores **positivos plausibles** con is_rent_price_known=false (caso Ferenc Puskas) | Silver conserva un precio solo si su flag es TRUE; si no, NULL. **La regla sigue el flag declarado por la fuente, no el signo del valor.** Los flags nunca se sobrescriben |
| 2 | 10 columnas 100% NULL con tipo inferido erróneo (INTEGER por defecto) | Profiling de completitud | El tipo lo fija el contrato de columnas (§5.3); gold las ignora |
| 3 | `built_year` 54% NULL, `sq_mt_useful` 62% NULL | Profiling de completitud | Se conservan como NULL (sin imputación en silver) |
| 4 | Anuncios sin superficie construida válida | 126 filas de la carga inicial | A cuarentena (`positive_sq_mt_built`) |
| 5 | Outliers de precio (problema distinto de la ausencia) | Análisis de distribución | Se conservan: un precio extremo puede ser real. *Previsto*: un aviso si el precio por m² supera cinco veces la media del barrio |
| 6 | `neighborhood_id` multivalor empaquetado en un string | Inspección | Silver conserva el texto; gold lo parsea (§3) |
| 7 | Atributos físicos repetidos con precios distintos | Grupos de hasta 10 filas | No es un error: obra nueva / republicaciones. Lo absorbe el modelo propiedad-anuncio |
| 8 | `street_number` 71% NULL, `street_name` 27% NULL | Profiling de completitud | Se conservan como NULL; impacto en la identidad documentado en §1.2 |
| 9 | Filas aparentemente idénticas salvo el `id` | ids 20862 y 20620 (Calle Ferenc Puskas, 50) | Se conservan todas: cada fila es un anuncio. Dos filas idénticas salvo el `id` son dos anuncios de la misma propiedad |

### 5.2 Reglas y cuarentena

La misma función genera todas las tablas silver: una vista evalúa las reglas, las filas válidas van a `silver.<tabla>` y las que
incumplen una regla de cuarentena van a `silver.<tabla>_quarantine`, con los nombres de las reglas que incumplen.
Las reglas viven fuera del código de la pipeline, en `utilities/rules/`, en tres niveles:

| Nivel | Efecto |
|---|---|
| Crítica | Para la pipeline: el contrato con la fuente está roto |
| Cuarentena | Manda la fila a la tabla de cuarentena, y la cuenta |
| Aviso | Solo la cuenta |

| Tabla silver | Crítica | Cuarentena | Aviso |
|---|---|---|---|
| `listings` | `has_listing_id` | `positive_sq_mt_built`, `valid_buy_price`, `has_neighborhood_id` | `no_rescued_data` |
| `price_changes` | `has_event_id` | `has_listing_id`, `positive_new_price` | `no_rescued_data` |
| `listing_publications` | `has_event_id`, `has_listing_id` | `has_event_ts` y las de `listings` | `no_rescued_data` |
| `listing_withdrawals`, `property_updates` | `has_event_id` | `has_listing_id`, `has_event_ts` | `no_rescued_data` |

- **La deduplicación va antes que las reglas**: un evento repetido no es una fila mala.
- **Los eventos se deduplican por `event_id`, en silver.** Bronze conserva los duplicados tal como llegan.
- Cuando NULL es un valor legítimo, la regla lo dice (`buy_price IS NULL OR buy_price > 0`): `NULL > 0` no es verdadero y contaría como fallo.

### 5.3 Principios

- **Bronze fiel a la fuente, siempre.** Ninguna corrección antes de silver.
- **Bronze solo añade metadatos de ingesta**, con prefijo `_` (`_ingested_at`, `_source_file`…). Describen el viaje
  del dato; nunca se modifica una columna de negocio.
- **Contrato de columnas:** silver declara el nombre y el tipo de cada columna del anuncio. Un valor que no encaja en su tipo pasa a NULL;
  una columna que el contrato no conoce para la pipeline, para que un cambio de esquema en la fuente nunca pase desapercibido.
- **Silver conserva todas las columnas** (limpias y tipadas); la selección de columnas es una decisión de gold.
- **NULL es la representación canónica de "no aplica / desconocido"** en las tablas. Nunca 0, nunca un centinela propio.
  El token `'NA'` solo existe dentro del cálculo de `property_key` (§1.2) y nunca se almacena.
- **Enriquecimiento sintético solo a través del simulador**, declarado en el README. El CSV nunca se "rellena".

---

## 6. Carga inicial y simulador de eventos

**Patrón: carga inicial + cambios incrementales.**
- **Carga inicial (batch, una vez):** el CSV es la foto del portal el día 0. Sus anuncios existen y están
  activos al empezar. Se carga una sola vez en `bronze.csv_houses_madrid`.
- **Cambios incrementales (streaming):** un simulador genera lo que pasa **después**, a partir del día 1,
  y lo escribe como eventos en la landing zone.

El simulador hace de **sistema fuente**, como el backend de un portal inmobiliario. Corre fuera de Databricks;
su única interfaz con el resto del sistema es S3.

**Principio: el simulador imita a la fuente, no la limpia.** Los anuncios nuevos llevan los datos en bruto, con
centinelas, NULLs y flags; la limpieza es trabajo de silver (§5). Tampoco emite identidades derivadas del
warehouse (`property_key`, §1.2).

### 6.1 Estructura de un evento

- **Sobre** (común a todos los tipos): `event_id`, `event_type`, `event_ts` (ISO-8601 UTC), `listing_id`.
- **Cuerpo** (según el tipo): ver tabla.
- Estructura plana: todos los campos en el primer nivel del JSON.
- Los nombres de los eventos son hechos en pasado.

| Evento | Cuerpo | Tabla silver | Alimenta en gold |
|---|---|---|---|
| `price_changed` | `old_price`, `new_price` | `price_changes` | fact_price_changes |
| `listing_published` | Las columnas del CSV: un anuncio nuevo creado a partir de una fila del CSV como plantilla | `listing_publications` | dim_property, dim_neighborhood, fact_listings (*prevista*) |
| `listing_withdrawn` | — (solo sobre) | `listing_withdrawals` | fact_listings (*prevista*) |
| `property_updated` | Los siete atributos de estado (grupo SCD2 de §4), con el estado completo tras el cambio | `property_updates` | dim_property (SCD2) |

Ejemplo de evento `price_changed`:

```json
{"event_id":"…","event_type":"price_changed","event_ts":"2026-01-02T10:14:05Z","listing_id":20862,"old_price":348000,"new_price":340000}
```

### 6.2 Funcionamiento

- **Reloj simulado.** El día 0 es la carga inicial. El estado guarda el último día
  simulado; cada ejecución (`--days N`) simula los N días siguientes.
- **Cambios de precio.** Cada día, el 2% de los anuncios activos en venta con precio conocido (`is_buy_price_known`) lo baja
  entre un 2% y un 8%.
- **Retiradas.** El 0,3% de los anuncios activos al día. Un anuncio que cambia de precio no se retira ese mismo día.
- **Anuncios nuevos.** En torno al 0,3% de los anuncios activos al día, copiando una fila del CSV como plantilla, con un `listing_id` nuevo
  (que continúa la numeración tras el mayor `id` del CSV) y un precio con un margen del ±10%. Alrededor del 30% vuelve a publicar la misma
  propiedad; el resto cambia de planta y de número de calle, así que es una propiedad distinta.
- **Cambios de la propiedad.** El 0,2% de los anuncios activos al día cambia uno o dos atributos de estado.
- **Aleatoriedad reproducible:** los generadores llevan una semilla derivada de (semilla global, fecha simulada).
  Regenerar un día produce exactamente los mismos eventos. El `event_id` sale del mismo generador,
  no de `uuid.uuid4()`, para que un día regenerado conserve sus `event_id`.
- **Estado** (`simulator/state.json`, fuera de git): último día simulado, anuncios activos, precios actuales, anuncios nuevos,
  cambios de las propiedades y siguiente `listing_id` libre. Si se pierde, `simulator/rebuild_state.py` lo reconstruye reproduciendo los días.
- **Orden de escritura: primero subir a S3, después guardar el estado.** Si el proceso muere entre ambos pasos,
  la siguiente ejecución regenera el mismo día con los mismos `event_id`: bronze recibe duplicados y silver
  los elimina por `event_id`. Es el patrón de entrega *at-least-once* + consumidor idempotente. El orden inverso
  perdería eventos sin dejar rastro.

### 6.3 Formato y ubicación

- **JSON Lines**: un evento por línea, sin indentar.
- **Ruta:** `landing/events/<event_type>/`. Un prefijo por tipo de evento → una tabla bronze por tipo (§7).
- **Un fichero por tipo de evento y día simulado**, con un identificador de ejecución en el nombre:
  un nombre nunca se repite.
- **La landing zone es append-only:** nunca se sobrescribe un fichero. Por defecto, Auto Loader no reprocesa
  un fichero que ya ha visto aunque cambie su contenido.
- **Los valores viajan como los escribe la fuente.** El simulador lee el CSV como texto: si infiere los tipos, pandas convierte las columnas
  enteras con nulos en float (`3` → `3.0`), y la misma propiedad tendría otra `property_key`.
- **Credenciales:** perfil de la AWS CLI con un usuario IAM de mínimo privilegio (solo `s3:PutObject`
  sobre `landing/*`). Nunca claves en el código.

---

## 7. Arquitectura de almacenamiento y operación

| Elemento | Decisión |
|---|---|
| Catálogos | `re_dev` y `re_prod`: un catálogo por entorno. El entorno es una sola variable al desplegar |
| Esquemas | `bronze`, `silver`, `gold` dentro de cada catálogo |
| Tablas | **Todas managed**: Unity Catalog gobierna su ciclo de vida y su mantenimiento (OPTIMIZE, VACUUM, estadísticas). Ninguna external |
| Carga inicial | CSV en un Volume managed (`bronze.data_inputs`), declarado en el bundle y protegido contra borrados accidentales |
| Landing zone | `s3://real-estate-lakehouse-s3/landing/events/<event_type>/`, registrada como external location. La escriben productores externos a Databricks (el simulador, con boto3). Las tablas no viven en este bucket |
| Tablas bronze | `csv_houses_madrid` y una tabla por tipo de evento: `events_price_changed`, `events_listing_published`, `events_listing_withdrawn`, `events_property_updated` |
| Pipeline | Una única Spark Declarative Pipeline con todo el medallion. Se ejecuta en modo triggered: semántica de streaming (incremental, exactly-once) con coste de batch |
| Ingesta | Auto Loader, para el CSV y para los eventos. Los schema hints fijan los tipos del sobre del evento y de los precios; el resto lo tipa silver con el contrato de columnas (§5.3) |
| Tipo de tabla | Streaming table para lo que se procesa una vez y en orden (bronze, silver, `fact_price_changes`, `dim_property`). Materialized view para el resultado de una consulta sobre el estado actual (`dim_neighborhood`, `dim_date`) |
| Checkpoint y tabla | **Son una pareja**, y la pipeline gestiona los dos. Un full refresh los borra juntos. En silver y gold es seguro mientras la capa anterior esté completa; en bronze, solo mientras sigan existiendo los ficheros de origen |
| Orquestación | Un Lakeflow Job lanza la pipeline cuando llegan ficheros nuevos a la landing zone (trigger de file arrival). En `dev` el trigger está en pausa |
| Despliegue | Pipeline, Job y Volume definidos como código con Declarative Automation Bundles, con targets `dev` y `prod`. `dev` se despliega a mano; `prod`, solo desde GitHub Actions cuando se mergea una pull request a `main` |
| Identidad de producción | Un service principal despliega, posee y ejecuta la pipeline y el Job de `prod`. Solo puede usar y crear objetos en `re_prod` y leer la landing zone. Las personas solo leen `prod` |
| Desplegar frente a ejecutar | Un despliegue actualiza código y configuración, y nunca procesa datos. Los procesa el Job cuando llegan ficheros. Las cargas iniciales y los full refresh se lanzan a mano |
| Tests y CI/CD | Tests unitarios de las funciones de transformación con pytest. GitHub Actions los ejecuta en cada pull request, y `main` no admite un merge si fallan. El despliegue valida antes el bundle, y solo se ejecuta un despliegue a la vez |

**Restricciones de Databricks Free Edition que condicionan el diseño:**
- Solo compute serverless; no se pueden modificar configuraciones de Spark.
- Una pipeline activa por tipo → todo el medallion vive en una única pipeline.
- Superar la cuota diaria apaga el compute hasta el día siguiente → la pipeline nunca es continua.
- Un único workspace → los entornos se separan por catálogo.

---

## 8. Alternativas consideradas y descartadas

| Alternativa | Por qué se descarta |
|---|---|
| Una fact de publicaciones | La publicación no tiene medidas propias: es el primer hito en la vida de un anuncio → una fecha en `fact_listings` |
| Solo `fact_listings` (sin transaction facts) | De un resumen no se recuperan los eventos; se perdería el histórico de cambios de precio |
| Guardar el porcentaje de cambio en `fact_price_changes` | Los ratios no se pueden sumar, y su media da un total incorrecto. Se calculan al consultar |
| Junk dimension con los flags `has_*` | Esos flags tienen dimensión natural: describen el inmueble → `dim_property`. Sacarlos rompería el SCD2 de los mutables (`has_ac`, calefacción…). Los flags del anuncio (`is_*_price_known`, `is_exact_address_hidden`, `is_parking_included_in_price`) son cuatro columnas: en almacenamiento columnar no compensa una tabla aparte |
| `dim_operation` | Solo tendría id + valor con dos valores posibles → degenerate dimension en el fact |
| Una fecha inventada (como 1001-01-01) para las fechas desconocidas | Rompe mínimos, medias y antigüedades, como cualquier otro centinela. La fecha desconocida es NULL, y en los facts apunta al miembro *Unknown* de `dim_date` |
| Precio desconocido como 0 | 0 parece un precio real y contamina cualquier AVG; los agregados ignoran NULL por sí solos |
| Centinelas detectados por signo (`< 0 → NULL`) | Hay centinelas positivos plausibles con `is_*_price_known = false`; la regla se basa en el flag |
| Descartar las filas que incumplen una regla | La pérdida sería invisible. En cuarentena se pueden contar, revisar y reprocesar |
| Rellenar columnas vacías con valores aleatorios | Produce combinaciones incoherentes y quita credibilidad. El enriquecimiento va por el simulador, declarado |
| Tablas external | Tras un DROP los ficheros quedan huérfanos, no hay mantenimiento automático y existen dos vías de acceso a los mismos datos |
| JSON indentado + `multiLine` | Cada fichero lo lee una sola tarea y obliga a un evento por fichero → miles de ficheros pequeños |
| Volver a publicar poco a poco los anuncios del CSV con el simulador | Reemitir datos que ya existen es artificial. El patrón real es una carga inicial de lo que existe más cambios incrementales |
| El simulador emite `property_key` | Es una identidad derivada del warehouse que la fuente no conoce. Si cambiara la regla de identidad habría que regenerar todos los eventos; calculada en silver, basta con reprocesar |
| `event_id` con `uuid.uuid4()` | No es reproducible: un día regenerado tendría `event_id` nuevos y sus duplicados serían indetectables |
| Deduplicar por clave natural (`listing_id` + `event_type` + `event_ts`) | No distingue un reenvío de dos eventos reales idénticos; solo el productor puede distinguirlos |
| Deduplicar con watermark | Olvida los `event_id` pasado un tiempo, y un fichero reenviado más tarde crearía duplicados. Con este volumen, guardarlos todos sale barato |
| Un único prefijo y una tabla bronze para todos los eventos | Esquema común lleno de columnas vacías y evolución acoplada entre tipos de evento |
| Un bucket por capa (`bronze-…`) | Bronze, silver y gold son tablas managed y no viven en el bucket. El bucket solo guarda la landing zone |
| Guardar en `dim_property` un array con sus anuncios | La relación ya está en cada anuncio (`property_key`): el array sería una segunda copia que se puede desincronizar, y cada anuncio nuevo crearía una versión SCD2 del inmueble sin que el inmueble cambie. Si hace falta la lista, se obtiene con una consulta |
| Propagar un cambio de precio a todos los anuncios de la misma propiedad | Inventa eventos que no ocurrieron: el otro anuncio mantiene su precio hasta que su anunciante lo cambie. Además, una bajada real contaría como N |
