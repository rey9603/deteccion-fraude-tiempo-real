# Guía de Ejecución (Runbook) — banorte-fraud-detection

Guía paso a paso para ejecutar el proyecto desde cero en Windows (conda o
venv) y qué esperar de cada comando.

---

## 1. Preparar el entorno

### Opción A — Conda (recomendada en tu flujo de trabajo)

```bat
:: Crear entorno con Python 3.12
conda create -n banorte-fraude python=3.12 -y
conda activate banorte-fraude

:: Instalar dependencias
cd banorte-fraud-detection
pip install -r requirements.txt
```

### Opción B — venv (Python estándar)

```bat
cd banorte-fraud-detection
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

En Linux/Mac el activate cambia a: `source .venv/bin/activate`

### Verificación rápida

```bat
python -c "import xgboost, shap, fastapi, sklearn; print('OK')"
```

Si imprime `OK`, el entorno está listo.

---

## 2. Orden de ejecución (importa el orden)

Todos los comandos se corren desde la carpeta `src/`:

```bat
cd src
```

### Paso 1 — Entrenar el modelo (~25-30 s)

```bat
python train.py
```

Qué hace: genera 120,000 transacciones sintéticas (con anillos de fraude,
saltos geográficos, card testing), calcula las features en modo streaming
(replay estilo Flink), entrena XGBoost con split out-of-time, optimiza el
umbral por costo de negocio y calcula la explicabilidad SHAP.

Qué produce:
- `models/fraud_model.json` — el modelo entrenado (lo necesitan los
  siguientes pasos: SIEMPRE corre train.py primero)
- `models/metrics.json` — AUC, recall, precisión, ahorro en MXN

Qué esperar en consola: AUC ~0.996, recall ~95%, ahorro ~$706k MXN.

### Paso 2 — Benchmark de latencia (~1-2 min)

```bat
python benchmark.py
```

Qué hace: scorea 5,000 transacciones una por una midiendo el tiempo de
feature extraction + inferencia + SHAP, y reporta percentiles.

Qué produce: `models/latency_report.json`

Qué esperar: p99 ~0.9 ms (solo inferencia) y ~2.7 ms (con SHAP). Los
números exactos varían por hardware, pero deben quedar muy por debajo
de 50 ms.

### Paso 3 — Levantar el API de scoring

```bat
uvicorn api:app --port 8000
```

Deja esta terminal abierta. En OTRA terminal (con el mismo entorno
activado), prueba:

```bat
curl -X POST http://localhost:8000/score -H "Content-Type: application/json" -d "{\"customer_id\": 1, \"timestamp\": \"2026-08-11T02:30:00\", \"amount\": 8500.0, \"mcc\": 7995, \"lat\": 25.6, \"lon\": -100.3, \"is_card_present\": 0}"
```

(En Windows cmd las comillas internas van escapadas con `\"`. En
PowerShell es más fácil usar `Invoke-RestMethod` o probar desde el
navegador en `http://localhost:8000/docs` — FastAPI genera una interfaz
interactiva automática, ideal para el demo en vivo.)

Qué esperar: `{"fraud_probability": 0.98+, "decision": "BLOCK",
"reason_codes": [...]}`

### Paso 4 — Agente de investigación

```bat
python agent.py
```

Qué hace: toma automáticamente una transacción fraudulenta de monto alto,
la investiga con 3 tool calls (contexto de alerta, historial del cliente,
búsqueda en política de fraude vía RAG), redacta el resumen de caso y
corre el eval de 8 checks.

Qué esperar: el CASE SUMMARY con secciones ALERT/EVIDENCE/POLICY/
RECOMMENDATION, el trace de herramientas y `"passed": true` en el eval.

También puedes investigar una transacción específica:

```bat
python agent.py 48
```

Backend LLM real (opcional): si defines la variable de entorno
`ANTHROPIC_API_KEY` e instalas `pip install anthropic`, el agente usa
tool calling real con Claude en lugar del plan determinista. Sin key,
usa el backend determinista — mismo loop, mismas tools, reproducible.

---

## 3. Problemas comunes

| Síntoma | Causa | Solución |
|---|---|---|
| `FileNotFoundError: fraud_model.json` | No corriste train.py primero | `python train.py` |
| `ModuleNotFoundError: xgboost` | Entorno no activado | `conda activate banorte-fraude` |
| El puerto 8000 está ocupado | Otro proceso lo usa | `uvicorn api:app --port 8001` |
| Latencias más altas que las reportadas | Hardware/antivirus | Normal; lo que importa es << 50 ms |
| `curl` falla en Windows | Comillas sin escapar | Usa `http://localhost:8000/docs` |

---

## 4. Demo sugerido para la entrevista (5 minutos)

1. **(30 s)** Muestra el diagrama y narra el flujo: pasarela → Kafka →
   Flink → scoring → decisión.
2. **(1 min)** `python train.py` ya corrido: abre `models/metrics.json`
   y señala el ahorro de $706k y el recall de 95%.
3. **(1 min)** Abre `models/latency_report.json`: p99 de 2.7 ms con
   explicabilidad incluida — 45+ ms de holgura en el SLA.
4. **(1.5 min)** Con el API corriendo, abre `http://localhost:8000/docs`
   y scorea en vivo la transacción del casino: BLOCK + reason codes SHAP.
5. **(1 min)** `python agent.py`: el agente investiga, cita POL-5.1 y el
   eval pasa 8/8. Cierra con: "el agente redacta, el analista decide".

Regla de oro del demo: ten TODO ya corrido antes de la entrevista y los
JSON abiertos en pestañas. Ejecuta en vivo solo el API y el agente, que
son rápidos y visuales. Nunca entrenes en vivo.
