# Lógica de Negocio — El Modelo de Costos y las Bandas de Decisión

## 1. Principio rector

Los modelos de fraude se optimizan **en pesos, no en AUC**. Toda decisión
técnica de este proyecto (umbral, bandas, explicabilidad) se deriva de una
función de costo de negocio explícita.

## 2. La función de costo

Para un umbral t, el costo total esperado en la ventana de evaluación es:

```
Costo(t) = Σ montos de fraudes NO detectados (FN)
         + (número de falsos positivos) × $150 MXN
```

- **Falso negativo (fraude que pasa):** el banco absorbe el monto completo
  vía contracargo. Costo directo, inmediato y medible.
- **Falso positivo (legítima bloqueada):** costo proxy de $150 MXN por
  fricción — llamada a soporte, molestia, riesgo de churn. En producción
  este proxy se calibra con datos reales de atención y abandono.

El umbral óptimo es `argmin Costo(t)` sobre una malla de umbrales, calculado
en la ventana out-of-time. **No es un número mágico: se recalibra en cada
reentrenamiento** porque depende de la distribución de scores del modelo.

## 3. Resultado de la referencia

Con el stream sintético (~$747k MXN de exposición a fraude en la ventana de
test), el modelo deja un costo residual de ~$41k: **reducción del 94.5%**.
El "costo de no hacer nada" (aprobar todo) es la vara contra la que se mide
todo el sistema.

## 4. Las tres bandas de decisión

| Banda | Score | Acción | Racional de negocio |
|---|---|---|---|
| APPROVE | < 0.45 | Aprobar sin fricción | La experiencia del cliente es también un activo |
| REVIEW | 0.45–0.80 | Step-up auth (3DS / biometría) | El cliente resuelve la ambigüedad en segundos: si es él, aprueba con un tap; si es el defraudador, no puede pasar. Convierte fricción en filtro |
| BLOCK | ≥ 0.80 | Rechazar + alerta a fraude | Solo cuando la evidencia es contundente, porque el bloqueo en falso cuesta doble: la venta de hoy y el cliente de mañana |

Los cortes de banda son también decisiones de costo, ajustables por
segmento (p. ej. más conservadores en clientes de alto valor).

## 5. Disponibilidad: fail-open con degradación por capas

La disponibilidad del pago es sagrada. Si el scoring no responde:
modelo → motor de reglas duras del switch → stand-in de la red
(parámetros pre-configurados con Visa/MC). Bloquear todos los pagos por una
falla del ML costaría más que el fraude de la ventana de caída. Este es el
motivo estructural del desacoplamiento vía Kafka (ADR-001).

## 6. El ciclo de valor completo

1. El modelo evita pérdida (ahorro medible vs baseline).
2. Las alertas generan casos; los analistas dictaminan.
3. Los dictámenes + contracargos confirmados son las etiquetas del siguiente
   reentrenamiento (llegan con semanas de retraso — por eso el monitoreo de
   drift no puede esperar etiquetas: PSI/CSI como alarma temprana).
4. El agente GenAI reduce el tiempo de triaje por caso — su ROI se mide en
   horas de analista, no en transacciones.
