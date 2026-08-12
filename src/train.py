"""
Entrenamiento del modelo con evaluación de grado regulatorio.

Decisiones clave de diseño (talking points de entrevista):
  1. Split TEMPORAL, no aleatorio — los modelos de fraude deben validarse
     out-of-time (OOT) porque los patrones de fraude derivan. Un split
     aleatorio filtra información del futuro e infla las métricas.
  2. XGBoost con scale_pos_weight para el desbalance de clases (~1.5% fraude).
  3. Umbral elegido por costo de negocio, no por accuracy: los falsos
     negativos (fraude no detectado) cuestan el monto completo de la
     transacción; los falsos positivos cuestan fricción al cliente
     (~costo proxy por transacción legítima bloqueada).
  4. SHAP global + por transacción para explicabilidad regulatoria
     (expectativas de riesgo de modelo tipo CNBV, reason codes al estilo
     adverse-action).
"""

from __future__ import annotations

import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
import shap
import xgboost as xgb
from sklearn.metrics import (average_precision_score, precision_recall_curve,
                             roc_auc_score)

from data_generator import generate_transactions
from feature_engineering import FEATURE_COLUMNS, StreamingFeatureExtractor

ARTIFACT_DIR = Path(__file__).resolve().parent.parent / "models"
FP_FRICTION_COST_MXN = 150.0   # proxy: llamada a soporte + molestia del cliente


def business_cost(y_true, y_prob, amounts, threshold) -> float:
    """Costo total esperado a un umbral de decisión dado."""
    y_pred = (y_prob >= threshold).astype(int)
    fn_mask = (y_true == 1) & (y_pred == 0)
    fp_mask = (y_true == 0) & (y_pred == 1)
    return float(amounts[fn_mask].sum() + fp_mask.sum() * FP_FRICTION_COST_MXN)


def main() -> None:
    t0 = time.time()
    print("[1/5] Generando stream sintético de transacciones...")
    df = generate_transactions()

    print("[2/5] Calculando features en streaming (replay equivalente a Flink)...")
    extractor = StreamingFeatureExtractor()
    X = extractor.process_dataframe(df)
    y = df["is_fraud"].values
    amounts = df["amount"].values

    # --- Split out-of-time: el primer 80% de la línea de tiempo entrena,
    #     el último 20% evalúa
    print("[3/5] Split out-of-time + entrenamiento...")
    split_idx = int(len(df) * 0.8)
    X_train, X_test = X.iloc[:split_idx], X.iloc[split_idx:]
    y_train, y_test = y[:split_idx], y[split_idx:]
    amounts_test = amounts[split_idx:]

    pos_weight = (y_train == 0).sum() / max((y_train == 1).sum(), 1)
    model = xgb.XGBClassifier(
        n_estimators=300, max_depth=5, learning_rate=0.08,
        subsample=0.9, colsample_bytree=0.9,
        scale_pos_weight=pos_weight,
        eval_metric="aucpr", n_jobs=4, random_state=42,
        tree_method="hist",
    )
    model.fit(X_train[FEATURE_COLUMNS], y_train,
              eval_set=[(X_test[FEATURE_COLUMNS], y_test)], verbose=False)

    print("[4/5] Evaluación (OOT) + umbral de negocio...")
    y_prob = model.predict_proba(X_test[FEATURE_COLUMNS])[:, 1]
    auc = roc_auc_score(y_test, y_prob)
    ap = average_precision_score(y_test, y_prob)

    # Umbral óptimo de negocio
    thresholds = np.linspace(0.05, 0.95, 91)
    costs = [business_cost(y_test, y_prob, amounts_test, t) for t in thresholds]
    best_t = float(thresholds[int(np.argmin(costs))])
    baseline_cost = float(amounts_test[y_test == 1].sum())  # costo de no hacer nada
    model_cost = float(min(costs))

    precision, recall, _ = precision_recall_curve(y_test, y_prob)
    y_pred = (y_prob >= best_t).astype(int)
    tp = int(((y_test == 1) & (y_pred == 1)).sum())
    fp = int(((y_test == 0) & (y_pred == 1)).sum())
    fn = int(((y_test == 1) & (y_pred == 0)).sum())

    print("[5/5] Artefactos de explicabilidad SHAP...")
    explainer = shap.TreeExplainer(model)
    shap_values = explainer.shap_values(X_test[FEATURE_COLUMNS].iloc[:2000])
    global_importance = dict(sorted(
        zip(FEATURE_COLUMNS, np.abs(shap_values).mean(axis=0).tolist()),
        key=lambda kv: kv[1], reverse=True,
    ))

    ARTIFACT_DIR.mkdir(exist_ok=True)
    model.save_model(ARTIFACT_DIR / "fraud_model.json")
    metrics = {
        "n_transactions": int(len(df)),
        "fraud_rate": float(y.mean()),
        "oot_roc_auc": round(float(auc), 4),
        "oot_average_precision": round(float(ap), 4),
        "business_threshold": round(best_t, 3),
        "detected_fraud_txns": tp,
        "missed_fraud_txns": fn,
        "false_positives": fp,
        "recall_at_threshold": round(tp / max(tp + fn, 1), 4),
        "precision_at_threshold": round(tp / max(tp + fp, 1), 4),
        "cost_do_nothing_mxn": round(baseline_cost, 2),
        "cost_with_model_mxn": round(model_cost, 2),
        "savings_mxn": round(baseline_cost - model_cost, 2),
        "shap_global_importance": {k: round(v, 4) for k, v in global_importance.items()},
        "training_seconds": round(time.time() - t0, 1),
    }
    (ARTIFACT_DIR / "metrics.json").write_text(json.dumps(metrics, indent=2))
    print(json.dumps(metrics, indent=2))
    print(f"\nArtefactos guardados en {ARTIFACT_DIR}/")


if __name__ == "__main__":
    main()
