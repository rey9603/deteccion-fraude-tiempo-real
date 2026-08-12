"""
Benchmark de latencia del camino de scoring.

Mide el pipeline en proceso (extracción de features -> inferencia ->
reason codes SHAP) sobre miles de transacciones y reporta p50 / p95 /
p99. Este es el número que importa para el SLA end-to-end de 50 ms: todo
lo externo a este proceso (Kafka, red) agrega milisegundos de un dígito.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

import numpy as np
import shap
import xgboost as xgb

from data_generator import generate_transactions
from feature_engineering import FEATURE_COLUMNS, StreamingFeatureExtractor

ARTIFACT_DIR = Path(__file__).resolve().parent.parent / "models"
N_WARMUP = 200
N_MEASURE = 5_000


def main() -> None:
    model = xgb.XGBClassifier()
    model.load_model(ARTIFACT_DIR / "fraud_model.json")
    booster = model.get_booster()
    explainer = shap.TreeExplainer(model)
    extractor = StreamingFeatureExtractor()

    df = generate_transactions(n_customers=500, n_transactions=N_WARMUP + N_MEASURE,
                               seed=7)
    records = df.to_dict("records")

    def score_one(rec: dict, with_shap: bool) -> float:
        t0 = time.perf_counter()
        feats = extractor.process(rec)
        x = np.array([[feats[c] for c in FEATURE_COLUMNS]], dtype=np.float32)
        dmat = xgb.DMatrix(x, feature_names=FEATURE_COLUMNS)
        _ = booster.predict(dmat)
        if with_shap:
            _ = explainer.shap_values(x)
        return (time.perf_counter() - t0) * 1000.0

    # Calentamiento (cachés JIT, asignadores de memoria)
    for rec in records[:N_WARMUP]:
        score_one(rec, with_shap=True)

    lat_no_shap = [score_one(r, False) for r in records[N_WARMUP:]]
    extractor2 = StreamingFeatureExtractor()
    lat_shap = []
    for rec in records[N_WARMUP:]:
        t0 = time.perf_counter()
        feats = extractor2.process(rec)
        x = np.array([[feats[c] for c in FEATURE_COLUMNS]], dtype=np.float32)
        dmat = xgb.DMatrix(x, feature_names=FEATURE_COLUMNS)
        _ = booster.predict(dmat)
        _ = explainer.shap_values(x)
        lat_shap.append((time.perf_counter() - t0) * 1000.0)

    def stats(lat):
        a = np.array(lat)
        return {"p50_ms": round(float(np.percentile(a, 50)), 3),
                "p95_ms": round(float(np.percentile(a, 95)), 3),
                "p99_ms": round(float(np.percentile(a, 99)), 3),
                "max_ms": round(float(a.max()), 3),
                "throughput_tps": round(1000.0 / float(a.mean()), 0)}

    report = {
        "n_transactions_measured": N_MEASURE,
        "inference_only": stats(lat_no_shap),
        "inference_plus_shap_reason_codes": stats(lat_shap),
        "sla_target_ms": 50,
        "note": ("Extracción de features + inferencia + SHAP por transacción "
                 "individual, un solo core. Producción agrega Kafka/red (~10-15 ms)."),
    }
    (ARTIFACT_DIR / "latency_report.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
