# Guía de Estudio — Métricas, Costos y el Caso de Doña Mari

Material de repaso personal para la entrevista. Dos partes: (1) las métricas
del modelo y la función de costo, explicadas desde cero; (2) la historia de
Doña Mari, que explica Kafka y Flink con un caso práctico.

---

# PARTE 1 — Métricas y función de costo

## Vocabulario básico

- **txn** = *transaction* (transacción). Jerga de la industria de pagos:
  "txn 48" = la transacción número 48. Relacionado: **TPS** = transacciones
  por segundo.

## La matriz de confusión: las 4 casillas de las que sale todo

El modelo le pone un score a cada transacción. Con el umbral se clasifica:
score ≥ 0.75 → "fraude"; score < 0.75 → "legítima". Al comparar contra la
realidad, cada transacción cae en una de 4 casillas:

| | Realidad: FRAUDE | Realidad: LEGÍTIMA |
|---|---|---|
| **Modelo dice: fraude** | ✅ **TP** (verdadero positivo) = 378 | ❌ **FP** (falso positivo) = 60 |
| **Modelo dice: legítima** | ❌ **FN** (falso negativo) = 32 | ✅ **TN** (verdadero negativo) = el resto |

En la corrida de referencia: atrapamos 378 fraudes (TP), se escaparon 32
(FN), y bloqueamos injustamente 60 legítimas (FP).

## La función de costo, con un mini ejemplo de 6 transacciones

**Fórmula:** `Costo(umbral) = Σ montos de los fraudes NO detectados (FN)
+ (número de FP × $150)`

Es decir: *lo que pierdo por los fraudes que se escaparon + lo que pierdo
por molestar clientes inocentes.*

| Txn | Monto | Realidad | Score | Con umbral 0.75, ¿qué pasa? |
|---|---|---|---|---|
| A | $5,000 | Fraude | 0.95 | Bloqueada → TP, no pierdo nada ✅ |
| B | $800 | Fraude | 0.60 | **Pasa → FN, pierdo $800** ❌ |
| C | $2,000 | Fraude | 0.40 | **Pasa → FN, pierdo $2,000** ❌ |
| D | $300 | Legítima | 0.10 | Pasa → TN, perfecto ✅ |
| E | $450 | Legítima | 0.85 | **Bloqueada → FP, fricción $150** ❌ |
| F | $600 | Legítima | 0.20 | Pasa → TN ✅ |

`Costo(0.75) = ($800 + $2,000) + (1 FP × $150) = $2,950`

**La asimetría clave:** el fraude que se escapa cuesta **su monto exacto**
(el banco lo devuelve vía contracargo: si eran $2,000, pierdes $2,000). El
falso positivo cuesta **$150 fijos** sin importar el monto — la compra era
legítima, no se pierde; los $150 son el proxy de la molestia (llamada a
soporte, riesgo de churn).

**Cómo se elige el umbral:** en el mismo ejemplo, baja el umbral a 0.50: la
txn B (score 0.60) ahora sí se bloquea → recuperas $800 sin nuevos FP.
`Costo(0.50) = $2,000 + $150 = $2,150`. ¡Mejor! Eso hace `train.py` con 91
umbrales sobre ~24,000 transacciones de la ventana de test: calcula el costo
de cada umbral y se queda con el valle de la curva. En la corrida de
referencia el valle quedó en 0.75:

`$31,768 (montos de los 32 fraudes escapados) + 60 × $150 = $9,000 → total $40,768`

- **cost_do_nothing** ($747,290) = la suma de los montos de TODOS los
  fraudes de la ventana (aprobar todo, sin modelo). Es la vara de comparación.
- **savings** ($706,521) = do_nothing − con_modelo → **94.5% de reducción**.

**Puntos finos para la entrevista:**
- El umbral no es un número mágico: es el mínimo de una curva de costos, y
  se recalibra en cada reentrenamiento.
- Si el negocio recalibra el costo de fricción (p. ej. un FP realmente
  cuesta $400 por churn), se reejecuta el barrido y el umbral óptimo se
  mueve solo. El modelo no cambia; la **política de decisión** sí. Separar
  modelo y política es diseño senior.
- Los fraudes que se escapan son los *chicos* (promedian ~$993): se parecen
  a compras normales. Los cash-outs grandes casi todos caen.

## Precision y Recall: dos preguntas distintas sobre las mismas casillas

**Recall (sensibilidad):** *de todos los fraudes que EXISTÍAN, ¿qué
fracción atrapé?*

```
Recall = TP / (TP + FN) = 378 / (378 + 32) = 378/410 = 0.922
```

Denominador = todo el fraude real. Recall bajo = dinero escapándose.

**Precision:** *de todo lo que YO MARQUÉ como fraude, ¿qué fracción
realmente lo era?*

```
Precision = TP / (TP + FP) = 378 / (378 + 60) = 378/438 = 0.863
```

Denominador = todas mis alarmas. Precision baja = clientes inocentes
molestos.

**Truco para no confundirlas:** ambas tienen TP arriba; cambia contra quién
comparas abajo. Recall compara contra los fraudes reales (+FN); Precision
contra tus alarmas (+FP).

**La tensión:** si bajas el umbral atrapas más (sube recall) pero disparas
más falsas alarmas (baja precision). Ninguna manda sola — manda el costo en
pesos, que arbitra el trade-off.

## ROC y AUC: evaluar el modelo SIN casarse con un umbral

Recall, precision y costo dependen del umbral elegido. ¿Cómo se mide qué
tan bueno es el *modelo en sí*, antes de elegir umbral?

**La curva ROC** (*Receiver Operating Characteristic*, nombre heredado de
los radares de la Segunda Guerra Mundial): prueba TODOS los umbrales
posibles de 0 a 1; para cada uno anota dos números: qué % del fraude
atrapas (recall, eje Y) y qué % de las legítimas bloqueas por error (tasa
de falsos positivos, eje X). Cada umbral es un punto; unidos dibujan la
curva.

- Un modelo que adivina al azar dibuja la diagonal (para atrapar 80% del
  fraude bloqueas 80% de todo).
- Un modelo perfecto sube vertical: 100% del fraude con 0% de legítimas
  bloqueadas.

**AUC = Area Under the Curve** (área bajo esa curva): resume toda la curva
en un número entre 0.5 (azar) y 1.0 (perfecto).

**Interpretación memorable:** AUC = la probabilidad de que, tomando un
fraude y una legítima al azar, el modelo le dé mayor score al fraude. Un
AUC de 0.9956 = el modelo ordena bien el 99.56% de esos pares. Mide la
capacidad de *ordenar* (separar las dos poblaciones por score),
independiente de dónde cortes después.

**Nota bajo desbalance:** con 1.5% de fraude, el ROC-AUC se ve optimista;
por eso también se reporta **average precision (AUCPR)** — el área bajo la
curva precision-recall — que es la métrica honesta con clases raras.

## El flujo completo en dos fases

1. **¿El modelo separa bien?** → AUC / average precision sobre la ventana
   out-of-time (sin umbral). El 0.9956 dice: sí, el score ordena casi
   perfecto.
2. **¿Dónde corto?** → el barrido de costos elige el umbral (0.75) que
   convierte ese buen ordenamiento en el mínimo de pesos perdidos. De ese
   corte salen las 4 casillas → y de las casillas, recall (92.2%),
   precision (86.3%) y el costo ($40,768).

**Primero la estadística valida al modelo; luego el negocio decide el
corte.**

---

# PARTE 2 — El caso de Doña Mari (Kafka y Flink explicados)

## El caso

Doña Mari desayuna en CDMX. A las **9:00** compra un café de **$85**. A las
**9:04**, gasolina de **$500**. A las **9:07**, alguien intenta un cargo de
**$9,000 desde Cancún** con su tarjeta clonada.

## KAFKA: la banda transportadora con memoria

Cada transacción del banco (miles por segundo, de todos los clientes) se
publica como un *evento* en Kafka. Kafka es una **banda transportadora
infinita donde los eventos quedan escritos en orden y nadie los puede
borrar**:

```
...| 9:00 Mari $85 | 9:00 Pedro $1,200 | 9:01 Luisa $300 | 9:04 Mari $500 |...
```

Sirve para tres cosas:

1. **Desacoplar.** El switch de autorización *escribe* el evento y sigue
   con su vida — no espera a que nadie lo procese. Si el sistema de ML se
   cae 10 minutos, las transacciones se siguen aprobando (fail-open) y los
   eventos se acumulan en la banda; cuando el ML revive, lee desde donde se
   quedó. Sin Kafka, una falla del ML tiraría los pagos del banco.
2. **Absorber picos.** Buen Fin a las 8 pm: 10,000 TPS de golpe. Kafka los
   encola sin despeinarse; los consumidores procesan a su ritmo.
3. **Replay.** Como nada se borra (retención de días o semanas), puedes
   "rebobinar la banda": reentrenar con el stream histórico o reprocesar un
   día con bug. Es la fuente de verdad de *qué pasó y en qué orden*.

**Detalle clave:** Kafka **particiona** por una llave — aquí `customer_id`.
Todos los eventos de Mari van a la misma partición, en orden. Eso habilita
lo que sigue.

## FLINK: el ejército de contadores con libretas

Flink está **permanentemente parado junto a la banda**, leyendo eventos
conforme pasan. Imagina mil contadores, cada uno con una libreta, y cada
cliente asignado a exactamente un contador. La libreta de cada cliente es
su **estado**: ventanas, sumas, última ubicación. Y las libretas viven en
**RAM** — no en una base de datos.

La libreta de Doña Mari, evento por evento:

**Llega [9:00, $85, CDMX]:** el contador abre la libreta (vacía) y anota:
ventana_1h = [$85], suma = $85, n = 1, última_ubicación = CDMX,
última_hora = 9:00.

**Llega [9:04, $500, CDMX]:** actualiza: ventana_1h = [$85, $500],
suma = $585, n = 2, última_ubicación = CDMX, última_hora = 9:04. **Solo
sumó y agregó a la lista — microsegundos.** No recalculó nada, no consultó
ninguna base de datos.

**Llega [9:07, $9,000, CANCÚN]:** el contador *primero lee* la libreta y
calcula las features **con lo que había ANTES de este evento** (sin fuga de
información): ¿cuánto se movió desde la última ubicación? CDMX → Cancún ≈
1,600 km. ¿En cuánto tiempo? 3 minutos. **Velocidad implícita: ~32,000
km/h.** ¿Monto vs su promedio? $9,000 / $292 ≈ 31×. Ese vector de features
sale disparado al modelo → score 0.99 → **BLOCK**. *Después* actualiza la
libreta.

Eso es Flink conceptualmente: **leer evento → consultar libreta → calcular
→ actualizar libreta → siguiente evento**. La magia es dónde vive la
libreta (RAM = nanosegundos) y cómo se actualiza (**incremental, O(1)**:
nunca recalcula la ventana completa).

## ¿Y si el contador se muere? — Checkpointing

Cada ~30 segundos, Flink **fotografía todas las libretas** y guarda la foto
en disco durable (p. ej. S3), junto con la **posición exacta en la banda de
Kafka**. Si una máquina explota, Flink levanta otra, restaura las libretas
de la última foto, y **rebobina Kafka a esa posición** para reprocesar solo
lo que faltaba. Sin perder ni duplicar eventos: **exactly-once**. Por eso
Kafka y Flink son pareja: el checkpointing de Flink solo funciona porque
Kafka permite rebobinar.

## ¿Flink guarda todos los resúmenes o solo el actual?

**Solo el actual.** La libreta se **sobrescribe**, no acumula historia:
cuando llega la txn de las 9:04, el contador tacha y actualiza el mismo
renglón (suma de $85 → $585). El resumen anterior deja de existir. Incluso
las ventanas van **expulsando** lo que expira (el `popleft()` del código).

La división de responsabilidades:

| Pregunta | Dueño | Dónde vive |
|---|---|---|
| ¿Qué pasó? (todos los eventos) | **Kafka** / data lake | Disco, inmutable |
| ¿Qué significa hasta este instante? (un resumen por cliente) | **Flink** | RAM, se sobrescribe |
| ¿Cómo estaba todo hace 30 s? (para revivir) | **Checkpoint** | Disco durable; solo las últimas 1-2 fotos |

Si el negocio necesita la *historia* de resúmenes (series semanales de
gasto), Flink la **emite hacia afuera** (a otro topic o a una base
analítica). Flink calcula y suelta; almacenar series históricas es trabajo
de una base de datos.

**Guardar solo el estado actual es lo que hace posible el O(1):** el estado
por cliente tiene tamaño constante (una suma, un contador, dos ventanas
acotadas) sin importar si lleva 10 o 10,000 transacciones. Millones de
clientes × estado constante = cabe en RAM = microsegundos.

## Frases para cerrar

- **"Kafka recuerda todo, Flink recuerda solo el presente, y el checkpoint
  recuerda el presente de hace 30 segundos por si hay que revivir."**
- **"Flink no decide; Flink mantiene la memoria fresca para que la decisión
  sea instantánea."**
- El camino **síncrono** de decisión (switch → features frescas → score →
  respuesta) y el camino **asíncrono** de actualización (Kafka → Flink →
  estado) están separados a propósito: la disponibilidad del pago nunca
  depende del stack de ML.

## Conexión con el código del proyecto

`CustomerState` en `feature_engineering.py` **es la libreta**, línea por
línea: los `deque` son las ventanas, `amount_sum`/`amount_count` el
acumulado, `last_lat/lon/ts` la última posición. El diccionario
`self._states = {customer_id: CustomerState}` es el keyed state completo. Y
`update_and_extract()` ejecuta la secuencia del contador: expulsa lo
expirado, calcula features *antes* de incluir el evento actual, y luego
actualiza. La migración a Flink real es mecánica: `CustomerState` →
`KeyedProcessFunction` con `ValueState`; la evicción por timestamp →
timers de event-time.
