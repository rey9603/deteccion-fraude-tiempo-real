# Detección de Fraude en Tiempo Real — Arquitectura de Referencia End-to-End

**Proyecto de referencia** — Scoring de fraude transaccional bajo 50 ms con
explicabilidad regulatoria, diseñado como implementación de referencia de una
arquitectura bancaria de producción (Kafka → Flink → Scoring ML → Decisión),
con la lógica de estado en streaming emulada fielmente en Python para que el
pipeline completo corra en una laptop.

Documentación complementaria en `docs/`:

| Documento | Contenido |
|---|---|
| `DECISIONES_ARQUITECTURA.md` | Registro de decisiones (ADRs): qué se decidió, alternativas y por qué |
| `LOGICA_NEGOCIO.md` | El modelo de costos, las bandas de decisión y el valor en pesos |
| `BUENAS_PRACTICAS.md` | Prácticas de ML en producción aplicadas en el proyecto |
| `VALIDACION_CASOS.md` | Casos de prueba con comportamiento esperado del sistema |
| `RUNBOOK_ES.md` | Guía de instalación, ejecución y demo |
| `GUION_DEFENSA_ES.md` | Preguntas anticipadas y respuestas |
| `arquitectura_fraude_es.svg` | Diagrama arquitectónico |

---

## 1. Vista general de la arquitectura

```
                        ┌─────────────────────────────────────────────────┐
                        │               Clúster Kubernetes                 │
                        │                                                  │
┌──────────┐  eventos  ┌┴───────┐  stream  ┌──────────────┐   features    │
│ Pasarela │──────────▶│ Kafka  │─keyed───▶│ Apache Flink │──────┐        │
│ de pagos │           │(búfer) │          │ JobManager + │      ▼        │
└──────────┘           └┬───────┘          │ TaskManagers │  ┌─────────┐  │
                        │                  │  estado RAM,  │  │ Scoring │  │
                        │                  │  checkpoints  │  │ XGBoost │  │
                        │                  └──────────────┘  │ + SHAP  │  │
                        │                                    └────┬────┘  │
                        └─────────────────────────────────────────┼───────┘
                                                                  ▼
                                              APPROVE / REVIEW / BLOCK
                                              + reason codes SHAP
                                                                  │
                                    ┌─────────────────────────────┴──────┐
                                    │  Consola de fraude / gestión de     │
                                    │  casos (agente GenAI de             │
                                    │  investigación con RAG — agent.py)  │
                                    └─────────────────────────────────────┘
```

### Por qué cada componente

| Componente | Rol | Por qué no la alternativa |
|---|---|---|
| **Kafka** | Búfer durable que desacopla la pasarela de pagos de los consumidores | Llamadas síncronas directas harían que la disponibilidad de la pasarela dependiera del stack de ML; Kafka absorbe picos (Buen Fin, quincena) sin tirar eventos |
| **Flink** | Cálculo de features con estado en streaming (estado por cliente en RAM) | Consultar una BD relacional por transacción = cuello de botella de E/S en disco; a 2,000+ TPS la BD mata el SLA. Los State Backends de Flink mantienen agregados en RAM distribuida con checkpointing para recuperación exactly-once |
| **Servicio XGBoost** | Inferencia sub-3 ms + reason codes SHAP | Las redes profundas agregan latencia y pierden explicabilidad nativa; el gradient boosting es el estándar de la industria en fraude tabular y pasa validación de riesgo de modelo con más facilidad |
| **Kubernetes** | Escalamiento horizontal de TaskManagers y réplicas de scoring; auto-recuperación | Las VMs fijas no siguen elásticamente las curvas de tráfico intradía |

### El presupuesto de 50 ms (medido, no estimado)

| Etapa | Presupuesto | Medido en este repo |
|---|---|---|
| Kafka produce + consume | ~5 ms | — (infra) |
| Lookup de features en Flink (RAM) | ~5 ms | emulado: incluido abajo |
| Salto de red al scorer | ~5 ms | — (infra) |
| **Extracción de features + inferencia** | ~10 ms | **p99 ≈ 1 ms** |
| **+ reason codes SHAP** | ~10 ms | **p99 ≈ 3-5 ms** |
| Decisión + respuesta | ~5 ms | — |
| **Holgura** | ~20 ms | cómoda |

Throughput medido en un solo core: **~1,200-1,700 TPS** (solo inferencia),
**~300-500 TPS** con SHAP por transacción. El escalamiento horizontal en K8s
lo multiplica linealmente.

---

## 2. Decisiones de diseño del modelo

**Validación out-of-time.** El split es temporal (el primer 80% de la línea
de tiempo entrena, el último 20% evalúa). Los splits aleatorios filtran
información del futuro e inflan las métricas — el fraude deriva, así que OOT
es la única evaluación honesta.

**Desbalance de clases.** `scale_pos_weight` maneja la tasa de fraude de
~1.5%; `aucpr` es la métrica de entrenamiento porque el ROC-AUC es
engañosamente optimista bajo desbalance fuerte.

**Umbral por costo de negocio, no por accuracy.** El umbral de decisión
minimiza el costo total esperado: el fraude no detectado cuesta el monto de
la transacción; cada falso positivo cuesta ~$150 MXN de fricción. Esto
convierte un problema estadístico en un estado de resultados. Ver
`docs/LOGICA_NEGOCIO.md`.

**Paridad entrenamiento/serving.** La misma clase `StreamingFeatureExtractor`
calcula features para entrenar (replay batch del stream) y para servir (un
evento a la vez). Elimina el training/serving skew — la falla silenciosa más
común de los sistemas de ML en tiempo real.

**Explicabilidad (SHAP).** Cada transacción scoreada devuelve sus 3
contribuidores SHAP principales como reason codes, para tres audiencias:
analistas de fraude, validación de modelos y reguladores (expectativas de
riesgo de modelo tipo CNBV).

## 3. Resultados medidos (stream sintético, 120k txns, 1.5% fraude)

Resultados de una corrida de referencia (los números exactos varían
ligeramente por versión de librerías y hardware — ver `models/metrics.json`
de tu propia corrida):

| Métrica | Valor |
|---|---|
| ROC-AUC OOT | ~0.995 |
| Average Precision OOT | ~0.96 |
| Recall @ umbral de negocio | ~92-95% |
| Precisión @ umbral de negocio | ~76-86% |
| Pérdida por fraude sin modelo | ~$747,000 MXN |
| Costo residual con modelo | ~$41,000 MXN |
| **Ahorro neto (ventana de test)** | **~$706,000 MXN (94.5%)** |

Principales drivers SHAP: `seconds_since_last_txn`,
`geo_distance_from_last_km`, `amount_to_avg_ratio`, `mcc_risk` — es decir, el
modelo aprendió patrones de velocidad y desviación de comportamiento, no solo
"monto grande = fraude".

*(Todo reproducible: `python train.py && python benchmark.py`.)*

## 4. Estructura del repositorio

```
banorte-fraud-detection/
├── README.md
├── requirements.txt
├── src/
│   ├── data_generator.py       # stream sintético estilo Kafka (anillos de fraude,
│   │                           #   velocidad geográfica, card testing, traslapes)
│   ├── feature_engineering.py  # estado por llave equivalente a Flink: agregados
│   │                           #   incrementales O(1), ventanas event-time
│   ├── train.py                # XGBoost + split OOT + umbral de negocio + SHAP
│   ├── api.py                  # scoring FastAPI: APPROVE/REVIEW/BLOCK + reason codes
│   ├── benchmark.py            # reporte de latencia p50/p95/p99
│   ├── agent_tools.py          # tools del agente: contexto de alerta, historial,
│   │                           #   recuperación de política de fraude (RAG)
│   └── agent.py                # agente de investigación: loop de tool calling,
│                               #   backend baseline determinista, harness de evals
├── docs/                       # documentación (ver tabla arriba)
└── models/                     # modelo entrenado + metrics.json + latency_report.json
```

## 5. Capa GenAI: agente de investigación de fraude

El agente vive FUERA del camino de decisión de 50 ms — sirve al circuito del
analista, donde la latencia de un LLM es aceptable y el tiempo de triaje es
el cuello de botella.

```
Alerta -> Loop del agente -> [get_alert_context | get_customer_history |
                              search_fraud_policy (RAG)] -> BORRADOR de caso
                                                             -> el HUMANO decide
```

Principios de diseño demostrados en `agent.py`:

- **Las tools son contratos.** Los schemas JSON desacoplan la caja de
  herramientas del backend LLM. Se incluyen dos backends: `AnthropicBackend`
  (tool calling real vía API cuando `ANTHROPIC_API_KEY` está definida) y
  `DeterministicBackend`, un plan de investigación guionizado.
- **El baseline guionizado es una feature, no un mock.** Todo agente debe
  compararse contra un plan fijo: si el LLM no le gana en el eval, no se ha
  ganado su costo y su latencia.
- **Human-in-the-loop estructural.** El agente redacta; el analista decide.
  El eval verifica explícitamente que el borrador nunca se declare final.
- **Evaluación y monitoreo de agentes.** Cada corrida emite un trace
  estructurado y `evaluate_case_summary()` corre checks de contrato derivados
  de la política POL-7.1. Checks de contrato primero, LLM-as-judge después.
- **RAG.** La recuperación de política usa TF-IDF por reproducibilidad; la
  interfaz es idéntica a embeddings + vector store (FAISS / Vertex AI Vector
  Search) — se cambia el retriever, se conserva el agente.

Ejecución: `python agent.py` (elige automáticamente un fraude de monto alto)
o `python agent.py <txn_id>`.

## 6. Inicio rápido

```bash
pip install -r requirements.txt
cd src
python train.py        # ~30 s: genera datos, entrena, evalúa, guarda artefactos
python benchmark.py    # reporte de latencia (p50/p95/p99)
uvicorn api:app --port 8000

curl -X POST http://localhost:8000/score -H "Content-Type: application/json" -d '{
  "customer_id": 1, "timestamp": "2026-08-11T02:30:00", "amount": 8500.0,
  "mcc": 7995, "lat": 25.6, "lon": -100.3, "is_card_present": 0
}'
# → {"fraud_probability": 0.99+, "decision": "BLOCK", "reason_codes": [...]}
```

Guía completa (entornos virtuales, problemas comunes, guion de demo):
`docs/RUNBOOK_ES.md`.

## 7. Ruta a producción (qué cambia a escala de banco)

1. **Capa de features** → jobs reales de Flink (PyFlink/Java) con State
   Backends heap o RocksDB, checkpointing a object storage, sinks exactly-once.
2. **Serving** → modelo detrás de un servicio gRPC de baja latencia o un
   endpoint de Vertex AI / SageMaker; despliegue campeón/retador con shadow
   scoring.
3. **Gobierno de modelos** → registro de modelos versionado, monitoreo OOT +
   estabilidad poblacional (PSI/CSI), revalidación periódica, supuestos
   documentados para revisión de riesgo de modelo.
4. **Ciclo de retroalimentación** → las etiquetas de fraude confirmado desde
   gestión de casos alimentan el reentrenamiento programado; las alarmas de
   drift disparan reentrenamiento anticipado.
5. **Capa GenAI** → el agente de investigación (este repo, `agent.py`) con
   retriever de embeddings, evals ampliados y trazabilidad completa —
   siempre con humano en el circuito para la disposición final.
