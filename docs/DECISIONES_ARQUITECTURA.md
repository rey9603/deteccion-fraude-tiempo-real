# Registro de Decisiones de Arquitectura (ADRs)

Cada decisión documenta: contexto, alternativas consideradas, decisión y
consecuencias. Formato ADR ligero.

---

## ADR-001 — Kafka como búfer de eventos (desacoplamiento)

**Contexto.** La pasarela/switch de autorización no puede depender de la
disponibilidad del stack de ML: los pagos son sagrados.
**Alternativas.** (a) Llamadas síncronas directas del switch al pipeline de
features; (b) cola simple (RabbitMQ); (c) Kafka.
**Decisión.** Kafka: log durable, particionado por `customer_id` (garantiza
orden por cliente), retención que habilita replay para reentrenamiento y
reprocesamiento, y throughput probado a escala bancaria.
**Consecuencias.** El sistema falla abierto: si el ML cae, los pagos siguen
(degradación por capas: modelo → reglas duras → stand-in de la red). Costo:
operar un clúster de Kafka (mitigable con servicio administrado).

## ADR-002 — Flink para features con estado (no BD relacional, no Redis)

**Contexto.** Las features de velocidad (conteos por ventana, saltos
geográficos) requieren estado por cliente actualizado en milisegundos.
**Alternativas.** (a) Consultar SQL por transacción; (b) Redis como estado +
lógica en un microservicio; (c) Flink.
**Decisión.** Flink: la BD relacional es cuello de botella de E/S a 2,000+
TPS; Redis resuelve la lectura pero no el cómputo (ventanas correctas ante
eventos fuera de orden, llegadas tardías y recuperación quedan como código
propio a mantener). Flink da semántica de event-time, estado exactly-once vía
checkpointing y escalamiento del estado por llave en un solo framework.
**Consecuencias.** Curva de aprendizaje para el equipo; mitigación: empezar
con Flink administrado (Kinesis Data Analytics / Dataflow). Redis se
conserva como caché de serving para features de perfil de cambio lento.

## ADR-003 — XGBoost como modelo de decisión (no red neuronal)

**Contexto.** Clasificación tabular con 1.5% de positivos, SLA < 50 ms y
requisito regulatorio de explicabilidad.
**Alternativas.** (a) Regresión logística; (b) Random Forest; (c) XGBoost;
(d) red neuronal / transformer de secuencias.
**Decisión.** XGBoost: estándar en fraude tabular, inferencia 1-3 ms en CPU,
SHAP exacto vía TreeExplainer, `scale_pos_weight` para desbalance,
validación de riesgo de modelo tratable. El transformer sobre secuencias
queda como retador en shadow mode (innovación balanceada contra riesgo).
**Consecuencias.** Requiere ingeniería de features explícita (que además es
la que aporta interpretabilidad de negocio).

## ADR-004 — Umbral por costo de negocio (no accuracy ni F1)

**Contexto.** Los errores tienen costos asimétricos: FN = monto completo del
fraude; FP = fricción al cliente (~$150 MXN proxy).
**Decisión.** Barrer umbrales y elegir el que minimiza el costo total
esperado en la ventana OOT. El umbral se recalibra en cada reentrenamiento.
**Consecuencias.** La conversación con el negocio se da en pesos, no en
métricas de ML. Ver `LOGICA_NEGOCIO.md`.

## ADR-005 — Tres bandas de decisión (APPROVE / REVIEW / BLOCK)

**Contexto.** Bloquear en falso es caro (venta perdida + churn). Existe
autenticación reforzada (3DS, push biométrico) como decisión intermedia.
**Decisión.** Banda intermedia REVIEW que enruta a step-up authentication:
el propio cliente resuelve la ambigüedad en segundos.
**Consecuencias.** Convierte parte del costo de fricción en un filtro casi
gratis; requiere integración con el flujo de autenticación del banco.

## ADR-006 — Paridad entrenamiento/serving por construcción

**Contexto.** El training/serving skew (features calculadas distinto en
entrenamiento y producción) es la falla silenciosa más común del ML en
tiempo real.
**Decisión.** Una sola clase (`StreamingFeatureExtractor`) computa features
en ambos caminos; entrenar es un replay del stream con el código de serving.
**Consecuencias.** El skew es estructuralmente imposible en este repo. En la
migración a Flink real, resolver con feature store o generación de ambos
caminos desde una definición única.

## ADR-007 — LLM fuera del camino de decisión

**Contexto.** El camino de autorización exige < 50 ms, determinismo y
auditabilidad; un LLM no cumple ninguna de las tres.
**Decisión.** El LLM vive en la capa del analista (agente de investigación):
redacta borradores de caso con RAG sobre política y tool calling; el humano
decide la disposición.
**Consecuencias.** Ataca el cuello de botella real (tiempo de triaje) sin
arriesgar el SLA ni la defensa regulatoria.

## ADR-008 — Baseline determinista para el agente

**Contexto.** ¿Cómo saber si el LLM aporta valor en la investigación?
**Decisión.** Un backend guionizado (mismo loop, mismas tools) como vara de
comparación; el LLM se despliega solo donde le gana al plan fijo en el eval.
**Consecuencias.** Demo reproducible sin API key; marco de evaluación A/B de
modelos sobre el mismo harness.

## ADR-009 — Emular Flink en Python para esta referencia

**Contexto.** El objetivo del repo es demostrar criterio de arquitectura,
modelado y negocio, ejecutable en una laptop.
**Decisión.** Emular el patrón de Flink (estado por llave, ventanas
event-time, actualización incremental O(1), features pre-evento) con la
clase `CustomerState`, en lugar de operar Kafka+Flink reales.
**Consecuencias.** El valor está en la semántica, no en el runtime; la
migración es mecánica (`CustomerState` → `KeyedProcessFunction` con
`ValueState`; evicción por timestamp → timers de event-time). Bonus: paridad
entrenamiento/serving garantizada (ADR-006).
