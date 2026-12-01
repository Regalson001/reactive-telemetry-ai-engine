from typing import Any

from .config import settings
from .models import Incident, TriageResponse


class IncidentTriage:
    """Provides deterministic triage, with optional LLM enrichment."""

    def __init__(self):
        self.client = None

        if settings.openai_api_key:
            try:
                from openai import AsyncOpenAI

                self.client = AsyncOpenAI(
                    api_key=settings.openai_api_key
                )
            except Exception:
                self.client = None

    def _rules_based_triage(
        self,
        incident: Incident,
    ) -> TriageResponse:
        metric = incident.metric.lower()

        playbooks: dict[str, dict[str, Any]] = {
            "cpu_usage": {
                "summary": "CPU utilisation is outside its expected baseline.",
                "causes": [
                    "Unexpected workload or traffic spike",
                    "Inefficient process or runaway task",
                    "Insufficient compute capacity",
                ],
                "actions": [
                    "Inspect top CPU-consuming processes",
                    "Review recent deployments and traffic changes",
                    "Scale compute capacity if sustained utilisation persists",
                ],
            },
            "memory_usage": {
                "summary": "Memory utilisation has moved beyond its expected baseline.",
                "causes": [
                    "Memory leak or unbounded cache growth",
                    "Traffic-driven increase in active workloads",
                    "Insufficient available memory",
                ],
                "actions": [
                    "Inspect process-level memory consumption",
                    "Check application logs for allocation errors",
                    "Review memory limits and restart policy",
                ],
            },
            "latency_ms": {
                "summary": "Service response latency is unusually high.",
                "causes": [
                    "Database or downstream service slowdown",
                    "Network congestion",
                    "Resource contention or overloaded workers",
                ],
                "actions": [
                    "Inspect API and database latency breakdowns",
                    "Check downstream dependency health",
                    "Review recent traffic and deployment changes",
                ],
            },
            "temperature_c": {
                "summary": "Device temperature has deviated from its baseline.",
                "causes": [
                    "Cooling system failure",
                    "High hardware utilisation",
                    "Environmental temperature increase",
                ],
                "actions": [
                    "Check cooling and ventilation",
                    "Inspect hardware utilisation",
                    "Escalate if temperature continues rising",
                ],
            },
            "packet_loss": {
                "summary": "Network packet loss is above its expected baseline.",
                "causes": [
                    "Network congestion",
                    "Unstable physical link",
                    "Faulty network equipment or configuration",
                ],
                "actions": [
                    "Inspect interface error counters",
                    "Run network path and connectivity checks",
                    "Review switch, router, and firewall health",
                ],
            },
        }

        playbook = playbooks.get(
            metric,
            {
                "summary": f"An unusual value was detected for {incident.metric}.",
                "causes": [
                    "Unexpected workload variation",
                    "Device or service degradation",
                    "Sensor or instrumentation issue",
                ],
                "actions": [
                    "Validate the telemetry source",
                    "Inspect the affected device and service logs",
                    "Compare against recent deployment and traffic changes",
                ],
            },
        )

        if incident.severity.value == "critical":
            actions = [
                "Prioritise investigation and notify the on-call engineer",
                *playbook["actions"],
            ]
        else:
            actions = playbook["actions"]

        return TriageResponse(
            incident_id=incident.incident_id,
            summary=playbook["summary"],
            probable_causes=playbook["causes"],
            recommended_actions=actions,
            confidence=0.78,
            generated_by="rules-engine",
        )

    async def generate(self, incident: Incident) -> TriageResponse:
        fallback = self._rules_based_triage(incident)

        if self.client is None:
            return fallback

        try:
            prompt = (
                "You are an SRE incident response assistant. "
                "Analyse this telemetry incident and return concise "
                "operational guidance. Do not claim to have performed "
                "any remediation. "
                f"Incident: {incident.model_dump_json()}"
            )

            response = await self.client.chat.completions.create(
                model=settings.openai_model,
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "Return JSON with keys: summary, "
                            "probable_causes, recommended_actions, confidence."
                        ),
                    },
                    {"role": "user", "content": prompt},
                ],
                response_format={"type": "json_object"},
                temperature=0.2,
            )

            import json

            content = response.choices[0].message.content or "{}"
            result = json.loads(content)

            return TriageResponse(
                incident_id=incident.incident_id,
                summary=result.get("summary", fallback.summary),
                probable_causes=result.get(
                    "probable_causes",
                    fallback.probable_causes,
                ),
                recommended_actions=result.get(
                    "recommended_actions",
                    fallback.recommended_actions,
                ),
                confidence=float(result.get("confidence", 0.85)),
                generated_by="openai",
            )

        except Exception:
            # Preserve service availability if the LLM is unavailable.
            return fallback


triage_service = IncidentTriage()
