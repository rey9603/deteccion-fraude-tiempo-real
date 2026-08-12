"""
Servicio de scoring en tiempo real (presupuesto < 50 ms).

Esta es la etapa de "model serving" de la arquitectura. En producción se
sitúa detrás de Flink (que enriquece el evento con features con estado)
y devuelve una decisión: APPROVE / REVIEW / BLOCK.

Desglose del presupuesto de latencia (objetivo end-to-end de 50 ms):
  Kafka produce/consume   ~ 5 ms
  Lookup de features Flink~ 5 ms   (estado en RAM, sin ida a BD)
  Salto de red al scorer  ~ 5 ms
  Inferencia del modelo   ~ 1-3 ms (este servicio — medido en benchmark.py)
  Decisión + respuesta    ~ 5 ms
  Holgura para el p99     ~ resto

Cada respuesta incluye reason codes basados en SHAP para que el equipo de
operación de fraude y los reguladores vean POR QUÉ se marcó la transacción.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import shap
import xgboost as xgb
from fastapi import FastAPI
from pydantic import BaseModel

from feature_engineering import FEATURE_COLUMNS, StreamingFeatureExtractor

ARTIFACT_DIR = Path(__file__).resolve().parent.parent / "models"

app = FastAPI(title="Servicio de Scoring de Fraude", version="1.0")

model = xgb.XGBClassifier()
model.load_model(ARTIFACT_DIR / "fraud_model.json")
booster = model.get_booster()
explainer = shap.TreeExplainer(model)
extractor = StreamingFeatureExtractor()  # en prod: el estado vive en Flink

THRESHOLD_BLOCK = 0.80
THRESHOLD_REVIEW = 0.45


class Transaction(BaseModel):
    customer_id: int
    timestamp: str
    amount: float
    mcc: int
    lat: float
    lon: float
    is_card_present: int


@app.post("/score")
def score(txn: Transaction) -> dict:
    import pandas as pd
    record = txn.model_dump()
    record["timestamp"] = pd.Timestamp(record["timestamp"])
    features = extractor.process(record)

    x = np.array([[features[c] for c in FEATURE_COLUMNS]], dtype=np.float32)
    dmat = xgb.DMatrix(x, feature_names=FEATURE_COLUMNS)
    prob = float(booster.predict(dmat)[0])

    if prob >= THRESHOLD_BLOCK:
        decision = "BLOCK"
    elif prob >= THRESHOLD_REVIEW:
        decision = "REVIEW"
    else:
        decision = "APPROVE"

    # Reason codes: los 3 contribuidores SHAP principales (explicabilidad regulatoria)
    shap_vals = explainer.shap_values(x)[0]
    top_idx = np.argsort(np.abs(shap_vals))[::-1][:3]
    reasons = [
        {"feature": FEATURE_COLUMNS[i],
         "value": round(float(x[0, i]), 3),
         "shap_contribution": round(float(shap_vals[i]), 4)}
        for i in top_idx
    ]

    return {
        "fraud_probability": round(prob, 4),
        "decision": decision,
        "reason_codes": reasons,
    }


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "model": "fraud_model.json"}
