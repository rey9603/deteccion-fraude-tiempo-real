"""
Ingeniería de features en streaming con estado.

Este módulo emula lo que Apache Flink calcula en producción con estado
por llave (por customer_id) mantenido en State Backends respaldados en
RAM. Cada transacción entrante actualiza los agregados de forma
*incremental* — sin ida a base de datos, sin escanear historia completa —
que es exactamente por lo que el camino en línea se mantiene dentro del
presupuesto de 50 ms.

En producción el equivalente es una KeyedProcessFunction de Flink con:
  - ValueState / ListState por llave de cliente
  - Ventanas deslizantes de event-time (5 min, 1 h, 24 h)
  - Checkpointing a almacenamiento durable para recuperación exactly-once

La clase `CustomerState` de abajo es la gemela batch/offline de esa
lógica, de modo que las features de entrenamiento y de serving se
calculan con el MISMO código (previene el training/serving skew).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

import numpy as np
import pandas as pd

FEATURE_COLUMNS = [
    "amount",
    "amount_to_avg_ratio",
    "txn_count_5min",
    "txn_count_1h",
    "amount_sum_1h",
    "seconds_since_last_txn",
    "geo_distance_from_last_km",
    "geo_velocity_kmh",
    "is_night",
    "is_card_present",
    "mcc_risk",
]

# Propensión empírica al fraude por giro comercial (en producción vendría
# de los datos históricos de contracargos).
MCC_RISK = {
    5411: 0.1, 5541: 0.1, 5812: 0.15, 5967: 0.7,
    5732: 0.5, 6011: 0.4, 7995: 0.9, 4722: 0.3,
}


def _haversine_km(lat1, lon1, lat2, lon2) -> float:
    r = 6371.0
    p1, p2 = np.radians(lat1), np.radians(lat2)
    dp, dl = np.radians(lat2 - lat1), np.radians(lon2 - lon1)
    a = np.sin(dp / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
    return float(2 * r * np.arcsin(np.sqrt(a)))


@dataclass
class CustomerState:
    """Estado por llave de un solo cliente (espejo del ValueState de Flink)."""
    window_5min: deque = field(default_factory=deque)   # (ts, monto)
    window_1h: deque = field(default_factory=deque)
    amount_sum: float = 0.0
    amount_count: int = 0
    last_ts: pd.Timestamp | None = None
    last_lat: float | None = None
    last_lon: float | None = None

    def update_and_extract(self, ts: pd.Timestamp, amount: float,
                           lat: float, lon: float, mcc: int,
                           is_card_present: int) -> dict:
        """Actualización incremental O(1) amortizado + extracción del vector de features."""
        # --- Expulsar entradas expiradas de las ventanas (semántica event-time) ---
        cutoff_5m = ts - pd.Timedelta(minutes=5)
        cutoff_1h = ts - pd.Timedelta(hours=1)
        while self.window_5min and self.window_5min[0][0] < cutoff_5m:
            self.window_5min.popleft()
        while self.window_1h and self.window_1h[0][0] < cutoff_1h:
            self.window_1h.popleft()

        # --- Features ANTES de incluir la txn actual (sin fuga de información) ---
        running_avg = (self.amount_sum / self.amount_count
                       if self.amount_count > 0 else amount)
        seconds_since_last = ((ts - self.last_ts).total_seconds()
                              if self.last_ts is not None else 86_400.0)
        if self.last_lat is not None:
            dist_km = _haversine_km(self.last_lat, self.last_lon, lat, lon)
            hours = max(seconds_since_last / 3600.0, 1e-3)
            velocity = min(dist_km / hours, 5_000.0)  # tope a valores físicamente absurdos
        else:
            dist_km, velocity = 0.0, 0.0

        features = {
            "amount": amount,
            "amount_to_avg_ratio": amount / max(running_avg, 1.0),
            "txn_count_5min": len(self.window_5min),
            "txn_count_1h": len(self.window_1h),
            "amount_sum_1h": sum(a for _, a in self.window_1h),
            "seconds_since_last_txn": seconds_since_last,
            "geo_distance_from_last_km": dist_km,
            "geo_velocity_kmh": velocity,
            "is_night": int(ts.hour < 6 or ts.hour >= 23),
            "is_card_present": is_card_present,
            "mcc_risk": MCC_RISK.get(mcc, 0.5),
        }

        # --- Actualizar el estado con la txn actual ---
        self.window_5min.append((ts, amount))
        self.window_1h.append((ts, amount))
        self.amount_sum += amount
        self.amount_count += 1
        self.last_ts, self.last_lat, self.last_lon = ts, lat, lon
        return features


class StreamingFeatureExtractor:
    """Procesa un stream ordenado de eventos, una transacción a la vez."""

    def __init__(self):
        self._states: dict[int, CustomerState] = {}

    def process(self, txn: dict) -> dict:
        state = self._states.setdefault(txn["customer_id"], CustomerState())
        return state.update_and_extract(
            ts=txn["timestamp"], amount=txn["amount"],
            lat=txn["lat"], lon=txn["lon"], mcc=txn["mcc"],
            is_card_present=txn["is_card_present"],
        )

    def process_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        """Replay batch del stream (cálculo de features en entrenamiento)."""
        feats = [self.process(row) for row in df.to_dict("records")]
        return pd.DataFrame(feats, index=df.index)
