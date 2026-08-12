"""
Herramientas del agente de investigación de fraude.

Tres herramientas, espejo de lo que un agente de producción llamaría:
  1. get_alert_context     -> score + reason codes SHAP de la txn marcada
  2. get_customer_history  -> transacciones recientes del cliente
  3. search_fraud_policy   -> recuperación sobre la política de fraude (RAG)

La recuperación de política usa TF-IDF aquí por reproducibilidad sin
dependencias. En producción esto se convierte en un modelo de embeddings
+ vector store (FAISS, Vertex AI Vector Search); la interfaz de cara al
agente es idéntica, y ese es el punto: las herramientas son contratos,
las implementaciones son intercambiables.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import shap
import xgboost as xgb
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity

from feature_engineering import FEATURE_COLUMNS, StreamingFeatureExtractor

ARTIFACT_DIR = Path(__file__).resolve().parent.parent / "models"

# --------------------------------------------------------------------------
# Base de conocimiento de política de fraude (en prod: los documentos reales
# del banco, fragmentados y embebidos en un vector store)
# --------------------------------------------------------------------------
POLICY_CHUNKS = {
    "POL-4.2 Patrones de card testing": (
        "Una secuencia de tres o mas transacciones de monto bajo (menos de "
        "$100 MXN) en una ventana corta, seguida de un intento de monto alto, "
        "es un patron de card testing (prueba de tarjeta). Disposicion: "
        "confirmar bloqueo, notificar al cliente, reponer la tarjeta. El "
        "analista debe verificar que los montos bajos no fueran suscripciones "
        "recurrentes antes de confirmar."
    ),
    "POL-4.5 Velocidad geografica": (
        "Las transacciones que implican una velocidad de viaje mayor a 900 "
        "km/h entre compras consecutivas indican credenciales comprometidas, "
        "salvo que el cliente tenga un aviso de viaje activo. Disposicion: "
        "bloquear y contactar al cliente por un canal verificado. Nunca usar "
        "numeros de contacto provistos en la propia transaccion disputada."
    ),
    "POL-5.1 Giros comerciales de alto riesgo": (
        "Las apuestas y casinos (MCC 7995) y el comercio electronico "
        "transfronterizo presentan tasas elevadas de fraude. La primera "
        "actividad en estos giros para un cliente sin historial previo "
        "requiere autenticacion reforzada en lugar de bloqueo directo, para "
        "balancear la perdida por fraude contra la friccion al cliente."
    ),
    "POL-6.3 Actividad nocturna sin tarjeta presente": (
        "Las transacciones sin tarjeta presente entre las 23:00 y las 06:00 "
        "hora local, combinadas con cualquier otra senal de riesgo (comercio "
        "nuevo, anomalia geografica, salto de monto), justifican una "
        "disposicion de REVISION. Una sola senal nocturna aislada no es "
        "suficiente para bloquear."
    ),
    "POL-7.1 Contacto al cliente y documentacion": (
        "Toda disposicion de BLOQUEO debe documentarse con: el score del "
        "modelo, los factores principales que contribuyeron, la seccion de "
        "politica aplicada y el resultado del intento de contacto. Los casos "
        "sin documentacion fallan la auditoria interna y la revision CNBV."
    ),
}


class PolicyRetriever:
    """Recuperación TF-IDF sobre fragmentos de política (sustituto del vector store)."""

    def __init__(self):
        self._ids = list(POLICY_CHUNKS.keys())
        corpus = [f"{k}. {v}" for k, v in POLICY_CHUNKS.items()]
        self._vectorizer = TfidfVectorizer()
        self._matrix = self._vectorizer.fit_transform(corpus)

    def search(self, query: str, top_k: int = 2) -> list[dict]:
        q = self._vectorizer.transform([query])
        sims = cosine_similarity(q, self._matrix)[0]
        order = np.argsort(sims)[::-1][:top_k]
        return [
            {"section": self._ids[i], "text": POLICY_CHUNKS[self._ids[i]],
             "relevance": round(float(sims[i]), 3)}
            for i in order if sims[i] > 0
        ]


class FraudToolbox:
    """Herramientas ejecutables ligadas al modelo entrenado y al stream de transacciones."""

    def __init__(self, transactions: pd.DataFrame):
        self.df = transactions
        self.model = xgb.XGBClassifier()
        self.model.load_model(ARTIFACT_DIR / "fraud_model.json")
        self.explainer = shap.TreeExplainer(self.model)
        self.retriever = PolicyRetriever()

    # -- Herramienta 1 -------------------------------------------------------------
    def get_alert_context(self, txn_id: int) -> dict:
        """Score y reason codes SHAP de la transacción marcada."""
        txn = self.df[self.df["txn_id"] == txn_id]
        if txn.empty:
            return {"error": f"txn_id {txn_id} not found"}
        row = txn.iloc[0]
        # Replay del stream del cliente hasta esta txn para tener el estado correcto
        hist = self.df[(self.df["customer_id"] == row["customer_id"])
                       & (self.df["timestamp"] <= row["timestamp"])]
        extractor = StreamingFeatureExtractor()
        feats = None
        for rec in hist.to_dict("records"):
            feats = extractor.process(rec)
        x = np.array([[feats[c] for c in FEATURE_COLUMNS]], dtype=np.float32)
        prob = float(self.model.predict_proba(x)[0, 1])
        shap_vals = self.explainer.shap_values(x)[0]
        top = np.argsort(np.abs(shap_vals))[::-1][:3]
        return {
            "txn_id": int(txn_id),
            "customer_id": int(row["customer_id"]),
            "amount_mxn": float(row["amount"]),
            "mcc": int(row["mcc"]),
            "timestamp": str(row["timestamp"]),
            "card_present": bool(row["is_card_present"]),
            "fraud_probability": round(prob, 4),
            "reason_codes": [
                {"feature": FEATURE_COLUMNS[i], "value": round(float(x[0, i]), 3),
                 "shap": round(float(shap_vals[i]), 4)} for i in top
            ],
        }

    # -- Herramienta 2 -------------------------------------------------------------
    def get_customer_history(self, customer_id: int, n: int = 8) -> dict:
        """Transacciones más recientes del cliente (comportamiento previo a la alerta)."""
        hist = (self.df[self.df["customer_id"] == customer_id]
                .sort_values("timestamp").tail(n))
        if hist.empty:
            return {"error": f"customer {customer_id} not found"}
        txns = [
            {"txn_id": int(r.txn_id), "timestamp": str(r.timestamp),
             "amount_mxn": float(r.amount), "mcc": int(r.mcc),
             "card_present": bool(r.is_card_present)}
            for r in hist.itertuples()
        ]
        return {"customer_id": int(customer_id), "recent_transactions": txns,
                "avg_amount_mxn": round(float(hist["amount"].mean()), 2)}

    # -- Herramienta 3 -------------------------------------------------------------
    def search_fraud_policy(self, query: str) -> dict:
        """Recupera las secciones más relevantes de la política de fraude (RAG)."""
        return {"query": query, "results": self.retriever.search(query)}


TOOL_SCHEMAS = [
    {
        "name": "get_alert_context",
        "description": ("Get the model score, transaction details and SHAP "
                        "reason codes for a flagged transaction."),
        "input_schema": {
            "type": "object",
            "properties": {"txn_id": {"type": "integer"}},
            "required": ["txn_id"],
        },
    },
    {
        "name": "get_customer_history",
        "description": ("Get the customer's recent transactions to compare "
                        "the alert against their normal behavior."),
        "input_schema": {
            "type": "object",
            "properties": {"customer_id": {"type": "integer"},
                           "n": {"type": "integer", "default": 8}},
            "required": ["customer_id"],
        },
    },
    {
        "name": "search_fraud_policy",
        "description": ("Search the bank's fraud policy for the sections "
                        "relevant to the observed pattern."),
        "input_schema": {
            "type": "object",
            "properties": {"query": {"type": "string"}},
            "required": ["query"],
        },
    },
]
