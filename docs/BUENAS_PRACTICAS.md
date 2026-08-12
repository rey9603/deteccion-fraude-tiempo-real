# Buenas Prácticas de ML en Producción Aplicadas en este Proyecto

## Validación y evaluación

- **Split out-of-time (OOT), nunca aleatorio,** para cualquier fenómeno que
  deriva en el tiempo (fraude, riesgo, churn). El split aleatorio filtra
  futuro y produce métricas que no se sostienen en producción.
- **Métrica acorde al desbalance:** con 1.5% de positivos, `aucpr` (average
  precision) sobre ROC-AUC, que es engañosamente optimista.
- **Escepticismo ante métricas perfectas:** un AUC de 1.0 en test no se
  celebra, se audita — es la firma clásica de leakage o de un problema
  artificialmente fácil. (Ocurrió en la primera versión de este proyecto y
  se resolvió endureciendo el generador de datos, no tocando el modelo.)
- **Features sin fuga:** todo cálculo usa estrictamente el estado ANTERIOR
  al evento que se scorea (ver `update_and_extract`).

## Ingeniería y reproducibilidad

- **Paridad entrenamiento/serving por construcción:** el mismo código de
  features en ambos caminos elimina el skew (ADR-006).
- **Semillas fijas** en generación de datos y entrenamiento: cualquier
  resultado del README es reproducible con dos comandos.
- **Artefactos versionables:** modelo + métricas + reporte de latencia se
  serializan juntos en `models/`; en producción, a un model registry.
- **Actualización incremental O(1)** del estado: el costo por evento es
  constante sin importar el historial del cliente — condición necesaria
  para escalar.

## Operación del modelo

- **SLA en percentiles, no promedios:** el promedio esconde la cola lenta;
  se reporta p50/p95/p99 y se dimensiona la holgura contra el p99.
- **Umbral como decisión de negocio recalibrable** en cada reentrenamiento.
- **Monitoreo de drift sin esperar etiquetas:** PSI sobre el score, CSI por
  feature; umbral de acción 0.25. Las etiquetas de fraude llegan semanas
  tarde (contracargos) — la alarma temprana no puede depender de ellas.
- **Campeón/retador con shadow scoring:** ningún modelo se promueve sin
  demostrar superioridad corriendo en sombra sobre tráfico real.
- **Fail-open con degradación por capas** (ver `LOGICA_NEGOCIO.md` §5).

## Explicabilidad y cumplimiento

- **Reason codes por decisión** (top-3 SHAP) en la respuesta del API: cada
  bloqueo individual es explicable ante el analista y el regulador.
- **Importancia global SHAP** en los artefactos de entrenamiento: insumo
  para validación de modelos y auditoría de features indebidas.
- **Documentación de decisiones** (ADRs) y de la lógica de costos: el
  gobierno de modelos exige poder reconstruir el porqué de cada elección.

## Agentes GenAI

- **El LLM nunca en el camino de decisión de tiempo real** (latencia,
  no-determinismo, costo). Su capa es la del analista.
- **Tools como contratos** (schemas JSON): backend intercambiable, evaluable
  A/B sobre el mismo harness.
- **Baseline determinista obligatorio:** el LLM se despliega solo donde le
  gana al plan fijo en el eval.
- **Human-in-the-loop estructural:** el agente redacta, el humano dictamina;
  el eval lo verifica explícitamente.
- **Trace estructurado por corrida:** qué tools, en qué orden, con qué
  entradas — la base del monitoreo de agentes en producción.
