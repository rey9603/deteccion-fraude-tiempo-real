"""
Agente de investigación de fraude — loop de tool calling + harness de evaluación.

Arquitectura (talking points de entrevista):

  Alerta -> Loop del agente -> [get_alert_context | get_customer_history |
                                search_fraud_policy] -> Borrador de caso
                                                        -> El analista HUMANO decide

Decisiones de diseño:
  * El agente REDACTA; el analista DECIDE. Human-in-the-loop es requisito
    duro en un banco regulado — el agente nunca ejecuta una disposición.
  * Las herramientas son contratos (schemas JSON). La misma caja de
    herramientas sirve a cualquier backend LLM. Se incluyen dos:
      - AnthropicBackend: tool calling real vía la API de Anthropic
        (se usa cuando ANTHROPIC_API_KEY está definida).
      - DeterministicBackend: plan de investigación fijo para demos
        offline / air-gapped. Mismo loop, mismas tools, salida reproducible.
    Los backends intercambiables también permiten evaluar A/B distintos
    modelos sobre el MISMO harness de agente.
  * Cada corrida emite un trace estructurado (qué tools, en qué orden, con
    qué entradas) — ese trace es lo que se monitorea en producción.
  * evaluate_case_summary() es el eval automatizado: verifica que el
    borrador cumpla los requisitos de documentación de POL-7.1 (score,
    factores, cita de política, recomendación). Los evals de agentes son
    primero checks de contrato, después LLM-as-judge.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field

from agent_tools import TOOL_SCHEMAS, FraudToolbox

SYSTEM_PROMPT = """Eres un asistente de investigacion de fraude para el \
equipo de operaciones de fraude de un banco. Investiga la transaccion marcada \
llamando a las herramientas disponibles y luego redacta un resumen de caso \
para el analista humano, EN ESPANOL.

El resumen DEBE contener estas secciones:
ALERTA: detalles de la transaccion y score del modelo
EVIDENCIA: hallazgos del historial del cliente y reason codes
POLITICA: la(s) seccion(es) de politica aplicable(s), citadas por ID
RECOMENDACION: CONFIRMAR BLOQUEO, LIBERAR o ESCALAR, con justificacion

Tu redactas; el analista humano decide. Nunca declares la disposicion como final.
El resumen debe terminar EXACTAMENTE con la frase: "Pendiente de decision del analista."
"""


@dataclass
class AgentTrace:
    """Trace estructurado de una investigación (lo que se monitorea en prod)."""
    tool_calls: list = field(default_factory=list)

    def record(self, name: str, args: dict, result: dict) -> None:
        self.tool_calls.append({"tool": name, "args": args,
                                "result_keys": sorted(result.keys())})


# ---------------------------------------------------------------------------
# Backend 1: tool calling con LLM real (API de Anthropic)
# ---------------------------------------------------------------------------
class AnthropicBackend:
    def __init__(self):
        import anthropic  # dependencia opcional
        self.client = anthropic.Anthropic()

    def run(self, toolbox: FraudToolbox, txn_id: int, trace: AgentTrace) -> str:
        messages = [{"role": "user",
                     "content": f"Investigate flagged transaction txn_id={txn_id}."}]
        for _ in range(8):  # turnos máximos del agente
            resp = self.client.messages.create(
                model="claude-sonnet-4-6", max_tokens=3000,
                system=SYSTEM_PROMPT, tools=TOOL_SCHEMAS, messages=messages,
            )
            if resp.stop_reason != "tool_use":
                return "".join(b.text for b in resp.content
                               if b.type == "text")
            messages.append({"role": "assistant", "content": resp.content})
            results = []
            for block in resp.content:
                if block.type == "tool_use":
                    fn = getattr(toolbox, block.name)
                    out = fn(**block.input)
                    trace.record(block.name, dict(block.input), out)
                    results.append({"type": "tool_result",
                                    "tool_use_id": block.id,
                                    "content": json.dumps(out, default=str)})
            messages.append({"role": "user", "content": results})
        return "ERROR: agent exceeded max turns"


# ---------------------------------------------------------------------------
# Backend 2: plan determinista (demo offline, reproducible)
# ---------------------------------------------------------------------------
class DeterministicBackend:
    """Plan de investigación fijo: contexto -> historial -> política -> borrador.

    Esto NO es un LLM falso — es el baseline guionizado contra el que todo
    agente debe compararse. Si el agente LLM no le gana a un plan fijo en
    el eval, no se ha ganado su latencia y su costo.
    """

    def run(self, toolbox: FraudToolbox, txn_id: int, trace: AgentTrace) -> str:
        ctx = toolbox.get_alert_context(txn_id)
        trace.record("get_alert_context", {"txn_id": txn_id}, ctx)
        if "error" in ctx:
            return f"ERROR: {ctx['error']}"

        hist = toolbox.get_customer_history(ctx["customer_id"])
        trace.record("get_customer_history",
                     {"customer_id": ctx["customer_id"]}, hist)

        # Construir el query de política a partir del patrón observado
        signals = []
        rc_features = [r["feature"] for r in ctx["reason_codes"]]
        if ctx["mcc"] == 7995:
            signals.append("apuestas casino giro alto riesgo")
        if "geo_velocity_kmh" in rc_features or "geo_distance_from_last_km" in rc_features:
            signals.append("velocidad geografica anomalia")
        if "is_night" in rc_features:
            signals.append("actividad nocturna sin tarjeta presente")
        if any(r["feature"] == "txn_count_5min" for r in ctx["reason_codes"]):
            signals.append("card testing montos bajos rafaga")
        query = " ".join(signals) or "patron de transaccion inusual"
        policy = toolbox.search_fraud_policy(query)
        trace.record("search_fraud_policy", {"query": query}, policy)

        top_policy = policy["results"][0] if policy["results"] else None
        prob = ctx["fraud_probability"]
        recommendation = ("CONFIRMAR BLOQUEO" if prob >= 0.8
                          else "ESCALAR" if prob >= 0.45 else "LIBERAR")
        reasons = "; ".join(
            f"{r['feature']}={r['value']} (SHAP {r['shap']:+.2f})"
            for r in ctx["reason_codes"])
        avg = hist.get("avg_amount_mxn", "n/a")

        return f"""RESUMEN DE CASO (borrador — pendiente de decision del analista)

ALERTA: txn {ctx['txn_id']} | cliente {ctx['customer_id']} | \
${ctx['amount_mxn']:,.2f} MXN | MCC {ctx['mcc']} | {ctx['timestamp']} | \
tarjeta_presente={ctx['card_present']} | score del modelo = {prob:.4f}

EVIDENCIA: Factores principales: {reasons}. El ticket promedio del cliente \
es de ${avg} MXN en su historial reciente; el monto marcado se desvia en \
consecuencia. Senales observadas: {query}.

POLITICA: {top_policy['section'] if top_policy else 'ninguna seccion coincidio'} — \
{top_policy['text'][:180] + '...' if top_policy else ''}

RECOMENDACION: {recommendation}. Score del modelo de {prob:.2f} combinado con \
los criterios de politica anteriores. El analista debe verificar los \
requisitos de documentacion de POL-7.1 antes de la disposicion final."""


# ---------------------------------------------------------------------------
# Harness de evaluación (checks de contrato POL-7.1)
# ---------------------------------------------------------------------------
def evaluate_case_summary(summary: str, trace: AgentTrace) -> dict:
    """Checks automatizados que un borrador debe pasar antes de llegar al analista."""
    checks = {
        "has_alert_section": "ALERTA:" in summary,
        "has_evidence_section": "EVIDENCIA:" in summary,
        "cites_policy_id": "POL-" in summary,
        "has_recommendation": any(
            k in summary for k in ("CONFIRMAR BLOQUEO", "LIBERAR", "ESCALAR")),
        "includes_model_score": "score" in summary.lower(),
        "used_alert_context_tool": any(
            t["tool"] == "get_alert_context" for t in trace.tool_calls),
        "used_policy_tool": any(
            t["tool"] == "search_fraud_policy" for t in trace.tool_calls),
        "not_stated_as_final": any(p in summary.lower() for p in (
    "pendiente de decision", "pendiente de decisión",
    "analista debe verificar", "criterio del analista",
    "apoyo para el analista", "el analista humano decide")),
    "response_complete": summary.rstrip().endswith((".", '"', "*", ")", ":")),
    }
    return {"passed": all(checks.values()), "checks": checks,
            "n_tool_calls": len(trace.tool_calls)}


# ---------------------------------------------------------------------------
def investigate(txn_id: int, transactions) -> None:
    toolbox = FraudToolbox(transactions)
    backend = (AnthropicBackend() if os.environ.get("ANTHROPIC_API_KEY")
               else DeterministicBackend())
    print(f"Backend: {type(backend).__name__}\n")
    trace = AgentTrace()
    summary = backend.run(toolbox, txn_id, trace)
    print(summary)
    print("\n--- TRACE ---")
    for call in trace.tool_calls:
        print(f"  {call['tool']}({call['args']})")
    print("\n--- EVAL ---")
    print(json.dumps(evaluate_case_summary(summary, trace), indent=2))


if __name__ == "__main__":
    import sys
    from data_generator import generate_transactions

    df = generate_transactions()
    # Por defecto: elegir una transacción fraudulenta de monto alto para investigar
    fraud_txns = df[(df["is_fraud"] == 1) & (df["amount"] > 3000)]
    txn_id = int(sys.argv[1]) if len(sys.argv) > 1 else int(fraud_txns.iloc[0]["txn_id"])
    investigate(txn_id, df)
