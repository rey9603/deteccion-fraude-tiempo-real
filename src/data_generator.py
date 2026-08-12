"""
Generador sintético de stream de transacciones.

Simula el stream de eventos que llegaría desde la pasarela de pagos a
través de Kafka. Cada transacción imita un evento con tarjeta presente /
no presente, con patrones de fraude realistas:

  - Anillos de fraude: ráfagas de transacciones pequeñas ("card testing")
    seguidas de un intento grande de cash-out.
  - Anomalías de velocidad geográfica: transacciones desde ubicaciones
    distantes con minutos de diferencia.
  - Actividad nocturna / en comercios inusuales.

El generador es deliberadamente determinista (con semilla) para que los
resultados sean reproducibles durante el demo.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

RNG_SEED = 42

MCC_CODES = {
    "grocery": 5411,
    "gas": 5541,
    "restaurant": 5812,
    "ecommerce": 5967,
    "electronics": 5732,
    "atm": 6011,
    "gambling": 7995,
    "travel": 4722,
}

# Mayor peso = más común en tráfico legítimo
LEGIT_MCC_WEIGHTS = {
    "grocery": 0.30, "gas": 0.20, "restaurant": 0.20, "ecommerce": 0.15,
    "electronics": 0.05, "atm": 0.07, "gambling": 0.01, "travel": 0.02,
}
FRAUD_MCC_WEIGHTS = {
    "grocery": 0.05, "gas": 0.05, "restaurant": 0.05, "ecommerce": 0.35,
    "electronics": 0.20, "atm": 0.10, "gambling": 0.15, "travel": 0.05,
}


def _sample_mcc(rng: np.random.Generator, weights: dict) -> int:
    names = list(weights.keys())
    probs = np.array([weights[n] for n in names])
    probs = probs / probs.sum()
    return MCC_CODES[rng.choice(names, p=probs)]


def generate_transactions(
    n_customers: int = 2_000,
    n_transactions: int = 120_000,
    fraud_rate: float = 0.015,
    seed: int = RNG_SEED,
) -> pd.DataFrame:
    """Genera un stream de transacciones etiquetado, ordenado por tiempo de evento."""
    rng = np.random.default_rng(seed)

    customer_ids = np.arange(1, n_customers + 1)
    # Perfil de gasto por cliente (ticket promedio log-normal)
    customer_mean_amount = rng.lognormal(mean=6.0, sigma=0.6, size=n_customers)
    customer_home_lat = rng.uniform(19.0, 25.9, size=n_customers)   # latitudes MX
    customer_home_lon = rng.uniform(-106.0, -98.0, size=n_customers)

    rows = []
    base_ts = pd.Timestamp("2026-07-01 00:00:00")
    n_fraud = int(n_transactions * fraud_rate)
    n_legit = n_transactions - n_fraud

    # ---- Tráfico legítimo ---------------------------------------------------
    cust_idx = rng.integers(0, n_customers, size=n_legit)
    # Timestamps con sesgo diurno sobre 30 días (pero los clientes reales
    # también compran de noche y viajan — ese traslape es lo que hace
    # difícil el problema)
    day_offset = rng.integers(0, 30, size=n_legit)
    hour = np.clip(rng.normal(14, 6, size=n_legit), 0, 23).astype(int)
    minute = rng.integers(0, 60, size=n_legit)
    # ~8% de los clientes son "viajeros" cuya ubicación salta legítimamente
    traveler_mask = rng.random(n_customers) < 0.08

    for i in range(n_legit):
        c = cust_idx[i]
        amount = max(10.0, rng.lognormal(np.log(customer_mean_amount[c]), 0.6))
        # compras grandes legítimas ocasionales (electrónica, viajes)
        if rng.random() < 0.02:
            amount = rng.uniform(2_000, 12_000)
        ts = base_ts + pd.Timedelta(days=int(day_offset[i]), hours=int(hour[i]),
                                    minutes=int(minute[i]))
        if traveler_mask[c] and rng.random() < 0.3:
            lat = customer_home_lat[c] + rng.choice([-1, 1]) * rng.uniform(2, 10)
            lon = customer_home_lon[c] + rng.choice([-1, 1]) * rng.uniform(2, 10)
        else:
            lat = customer_home_lat[c] + rng.normal(0, 0.05)
            lon = customer_home_lon[c] + rng.normal(0, 0.05)
        rows.append({
            "customer_id": int(customer_ids[c]),
            "timestamp": ts,
            "amount": round(float(amount), 2),
            "mcc": _sample_mcc(rng, LEGIT_MCC_WEIGHTS),
            "lat": lat,
            "lon": lon,
            "is_card_present": int(rng.random() < 0.7),
            "is_fraud": 0,
        })

    # ---- Tráfico fraudulento (anillos de card-testing + cash-out) -----------
    fraud_count = 0
    while fraud_count < n_fraud:
        c = rng.integers(0, n_customers)
        # 60% fraude nocturno, 40% se mezcla con el tráfico diurno
        if rng.random() < 0.6:
            f_hour = int(rng.choice([0, 1, 2, 3, 23]))
        else:
            f_hour = int(np.clip(rng.normal(14, 5), 0, 22))
        ring_start = base_ts + pd.Timedelta(
            days=int(rng.integers(0, 30)), hours=f_hour,
            minutes=int(rng.integers(0, 60)),
        )
        # 70% ubicación distante, 30% fraude local (tarjeta clonada usada cerca)
        if rng.random() < 0.7:
            f_lat = customer_home_lat[c] + rng.choice([-1, 1]) * rng.uniform(3, 12)
            f_lon = customer_home_lon[c] + rng.choice([-1, 1]) * rng.uniform(3, 12)
        else:
            f_lat = customer_home_lat[c] + rng.normal(0, 0.1)
            f_lon = customer_home_lon[c] + rng.normal(0, 0.1)

        ring_size = int(rng.integers(2, 8))
        card_present_fraud = int(rng.random() < 0.2)  # skimming
        for k in range(ring_size):
            if fraud_count >= n_fraud:
                break
            is_cashout = k == ring_size - 1
            if is_cashout:
                # los montos de cash-out se traslapan con compras grandes legítimas
                amount = rng.uniform(800, 15_000)
            else:
                # card testing O montos de apariencia normal para evadir reglas
                amount = (rng.uniform(5, 60) if rng.random() < 0.6
                          else rng.uniform(100, 900))
            rows.append({
                "customer_id": int(customer_ids[c]),
                "timestamp": ring_start + pd.Timedelta(seconds=int((k + 1) * rng.integers(20, 600))),
                "amount": round(float(amount), 2),
                "mcc": _sample_mcc(rng, FRAUD_MCC_WEIGHTS),
                "lat": f_lat + rng.normal(0, 0.02),
                "lon": f_lon + rng.normal(0, 0.02),
                "is_card_present": card_present_fraud,
                "is_fraud": 1,
            })
            fraud_count += 1

    df = pd.DataFrame(rows).sort_values("timestamp").reset_index(drop=True)
    df["txn_id"] = np.arange(len(df))
    return df


if __name__ == "__main__":
    df = generate_transactions()
    print(df["is_fraud"].value_counts())
    df.to_parquet("data_stream.parquet")
    print(f"Se generaron {len(df):,} transacciones -> data_stream.parquet")
