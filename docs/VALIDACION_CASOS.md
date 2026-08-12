# Validación de Casos — Comportamiento Esperado del Sistema

Casos de prueba que validan el comportamiento end-to-end. Los casos 1-4 se
pueden ejecutar contra el API (`uvicorn api:app --port 8000`, interfaz
interactiva en http://localhost:8000/docs); los casos 5-6 contra el agente.

> Nota: el extractor de features del API mantiene estado en memoria por
> proceso — el orden de los requests de una misma sesión afecta las features
> de velocidad (así debe ser: es el patrón de estado en streaming).

## Caso 1 — Cargo nocturno de alto riesgo (BLOQUEO esperado)

```json
{"customer_id": 9001, "timestamp": "2026-08-11T02:30:00", "amount": 8500.0,
 "mcc": 7995, "lat": 25.6, "lon": -100.3, "is_card_present": 0}
```
**Esperado:** `decision = BLOCK`, probabilidad > 0.9. Reason codes dominados
por `mcc_risk` (0.9, casino) y señales nocturnas / de monto.
**Valida:** detección de la combinación giro de riesgo + nocturno + CNP.

## Caso 2 — Compra cotidiana diurna (APROBACIÓN esperada)

```json
{"customer_id": 9002, "timestamp": "2026-08-11T14:15:00", "amount": 350.0,
 "mcc": 5411, "lat": 19.43, "lon": -99.13, "is_card_present": 1}
```
**Esperado:** `decision = APPROVE`, probabilidad baja.
**Valida:** que el sistema no fricciona el tráfico normal (súper, tarjeta
presente, horario diurno).

## Caso 3 — Velocidad geográfica imposible (escalamiento esperado)

Mismo `customer_id` en dos requests consecutivos:
```json
{"customer_id": 9003, "timestamp": "2026-08-11T10:00:00", "amount": 400.0,
 "mcc": 5812, "lat": 19.43, "lon": -99.13, "is_card_present": 1}
{"customer_id": 9003, "timestamp": "2026-08-11T10:06:00", "amount": 6200.0,
 "mcc": 5732, "lat": 21.16, "lon": -86.85, "is_card_present": 0}
```
**Esperado:** el segundo request escala a REVIEW o BLOCK; entre los reason
codes aparecen `geo_velocity_kmh` / `geo_distance_from_last_km` (CDMX →
Cancún en 6 minutos ≈ >12,000 km/h).
**Valida:** las features de estado (el corazón del patrón Flink).

## Caso 4 — Ráfaga de card testing (escalamiento esperado)

4-5 requests del mismo cliente con montos de $10-$50 en pocos minutos,
seguidos de uno de $7,000 (MCC 5967, CNP).
**Esperado:** el intento grande sale con probabilidad alta; reason codes con
`txn_count_5min` / `txn_count_1h` elevados.
**Valida:** ventanas de conteo y el patrón de anillo de fraude.

## Caso 5 — Agente sobre un fraude confirmado

```
python agent.py        # elige un fraude de monto alto del stream
```
**Esperado:** borrador con las 4 secciones (ALERTA/EVIDENCIA/POLITICA/
RECOMENDACION), cita de política por ID (POL-x.x), trace con 3 tool calls,
y eval `"passed": true` (8/8 checks).
**Valida:** loop de tool calling, RAG de política, contrato de documentación
POL-7.1 y human-in-the-loop (el borrador nunca se declara final).

## Caso 6 — Robustez del agente ante entrada inválida

```
python agent.py 999999
```
**Esperado:** el agente termina con mensaje de error controlado
(`txn_id ... not found` (mensaje de error de la tool)), sin traceback.
**Valida:** manejo de errores en las tools.

## Criterios de aceptación globales

| Verificación | Criterio |
|---|---|
| Latencia | p99 (inferencia + SHAP) ≪ 50 ms en `benchmark.py` |
| Métricas OOT | AUC > 0.98, recall > 0.90 en `metrics.json` |
| Ahorro | > 90% de reducción vs costo de no hacer nada |
| Eval del agente | 8/8 checks en la corrida por defecto |
| Reproducibilidad | Dos corridas de `train.py` producen métricas idénticas (semilla fija) |
