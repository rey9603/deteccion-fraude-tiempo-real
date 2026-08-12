# Guion de Defensa — Preguntas Anticipadas y Respuestas

## Pitch de apertura (60 segundos)

"Construí una referencia funcional end-to-end de la arquitectura de fraude en
tiempo real: un stream sintético de transacciones con anillos de fraude
realistas, la capa de features con estado al estilo Flink emulada con la misma
lógica incremental (agregados de ventana O(1) en memoria), un modelo XGBoost
validado out-of-time con umbral por costo de negocio, y un servicio de scoring
en FastAPI que devuelve la decisión más reason codes SHAP. El p99 medido es
menor a 3 ms incluyendo explicabilidad — dejando más de 45 ms de holgura en el
SLA de 50 ms para Kafka y red. Todo es reproducible con dos comandos."

## Preguntas técnicas probables

**P: ¿Por qué Flink y no solo Redis + un microservicio?**
Redis resuelve la latencia de lectura pero no el cómputo: alguien tiene que
mantener correctamente los agregados de ventana ante eventos fuera de orden,
llegadas tardías y recuperación de fallas. Flink da semántica de event-time,
estado exactly-once vía checkpointing y escalamiento horizontal del estado por
llave, todo en un solo framework. Redis sigue siendo útil como caché de serving
para features de perfil que cambian lento.

**P: ¿Por qué XGBoost y no una red neuronal / transformer?**
Para fraude tabular, gradient boosting sigue siendo el benchmark: mejor
eficiencia de muestra, inferencia de 1-3 ms en CPU sin costo de GPU, soporte
nativo de SHAP y una validación de riesgo de modelo mucho más sencilla.
Consideraría modelos de secuencia (transformers sobre historiales de
transacciones) como retador, evaluado en modo sombra — innovación balanceada
contra riesgo.

**P: Tu AUC es 0.996 — ¿no es sospechoso?**
Con datos sintéticos, sí sale alto — endurecí el generador a propósito (fraude
diurno, skimming con tarjeta presente, clientes viajeros legítimos, montos
traslapados) precisamente porque mi primera versión dio un 1.0 perfecto, que
es la firma clásica de leakage. En producción esperaría un AUC en el rango
0.92–0.97. Lo importante es el *proceso* de validación: split out-of-time,
features calculadas estrictamente con el estado previo a la transacción, y el
mismo código para entrenamiento y serving.

**P: ¿Cómo manejas el drift de concepto?**
Tres capas: (1) monitoreo PSI/CSI sobre distribuciones de features y scores,
(2) seguimiento de recall con etiquetas retrasadas conforme se confirman los
contracargos, (3) reentrenamiento programado más reentrenamiento disparado por
alarmas de drift, siempre vía campeón/retador con shadow scoring antes de
promover.

**P: ¿Dónde entra la GenAI en fraude?**
No en el camino de decisión de 50 ms — la latencia y el no-determinismo de un
LLM no pertenecen ahí. Entra en el circuito del analista: un agente de
investigación con RAG sobre la política de fraude y tool calling hacia el
historial de casos y transacciones, que redacta resúmenes de caso y sugiere
dictámenes. El humano en el circuito mantiene la responsabilidad, y ataca el
cuello de botella real: el tiempo de triaje del analista.

**P: ¿Cómo genera valor medible?**
El umbral mismo es una decisión de P&L: en la ventana de prueba el modelo
convierte $747 mil MXN de exposición a fraude en $41 mil de costo residual —
una reducción del 94.5% — mientras que los falsos positivos (fricción al
cliente) están explícitamente costeados en la optimización. Ese es el framing
que llevaría al negocio: los modelos de fraude se optimizan en pesos, no en
AUC.

**P: ¿Explicabilidad regulatoria?**
Reason codes SHAP por transacción en la respuesta del API (top-3
contribuidores), importancia global SHAP en los artefactos de entrenamiento,
validación OOT documentada y modelos versionados. Eso mapea a las expectativas
de riesgo de modelo tipo CNBV: el banco puede explicar cualquier decisión de
bloqueo individual.

## Trade-offs para mencionar proactivamente (demuestra seniority)

- SHAP por transacción cuadruplica la latencia (0.9 → 2.7 ms p99). Aquí sigue
  siendo barato, pero a mayor escala calcularía reason codes solo para
  decisiones de REVISAR/BLOQUEAR, no para aprobaciones.
- La decisión de 3 bandas (APROBAR/REVISAR/BLOQUEAR) es una elección de
  producto deliberada: BLOQUEAR es caro cuando se equivoca, así que la banda
  intermedia enruta a autenticación reforzada (3DS, push biométrico) en lugar
  de rechazos duros.
- Los datos sintéticos prueban la arquitectura, no el modelo. El día uno en el
  puesto es una auditoría de datos: calidad de etiquetas, retraso de
  contracargos, contaminación histórica de las etiquetas por reglas previas.
