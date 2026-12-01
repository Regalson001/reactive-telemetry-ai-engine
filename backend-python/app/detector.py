from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Any

import numpy as np

from .config import settings
from .models import Incident, Severity, TelemetryEvent


class AnomalyDetector:
    """Rolling statistical anomaly and drift detector."""

    def __init__(
        self,
        window_size: int | None = None,
        z_threshold: float | None = None,
        drift_window: int | None = None,
    ):
        self.window_size = window_size or settings.anomaly_window
        self.z_threshold = z_threshold or settings.anomaly_z_threshold
        self.drift_window = drift_window or settings.drift_window

        self.samples: dict[str, deque[float]] = defaultdict(
            lambda: deque(maxlen=self.window_size)
        )

        self.incidents: deque[Incident] = deque(maxlen=500)

    @staticmethod
    def _series_key(event: TelemetryEvent) -> str:
        return f"{event.device_id}:{event.metric}"

    def process(self, event: TelemetryEvent) -> Incident | None:
        key = self._series_key(event)
        history = self.samples[key]

        value = float(event.value)
        anomaly = False
        severity = Severity.info
        message = ""

        if len(history) >= 5:
            values = np.asarray(history, dtype=float)
            mean = float(np.mean(values))
            std = float(np.std(values))

            if std > 1e-9:
                z_score = abs((value - mean) / std)

                if z_score >= self.z_threshold:
                    anomaly = True
                    severity = (
                        Severity.critical
                        if z_score >= self.z_threshold * 1.75
                        else Severity.warning
                    )
                    message = (
                        f"{event.metric} anomaly detected on "
                        f"{event.device_id}: value {value:.2f}, "
                        f"rolling mean {mean:.2f}, z-score {z_score:.2f}."
                    )
            elif abs(value - mean) > max(abs(mean) * 0.25, 1.0):
                anomaly = True
                severity = Severity.warning
                message = (
                    f"{event.metric} deviated from a stable baseline "
                    f"on {event.device_id}."
                )

        history.append(value)

        if len(history) >= self.drift_window * 2:
            recent = np.asarray(
                list(history)[-self.drift_window:],
                dtype=float,
            )
            previous = np.asarray(
                list(history)[-self.drift_window * 2:-self.drift_window],
                dtype=float,
            )

            previous_mean = float(np.mean(previous))
            recent_mean = float(np.mean(recent))

            baseline = max(abs(previous_mean), 1.0)
            relative_change = abs(recent_mean - previous_mean) / baseline

            if relative_change >= 0.35 and not anomaly:
                anomaly = True
                severity = Severity.warning
                message = (
                    f"Possible drift detected for {event.metric} on "
                    f"{event.device_id}: recent average "
                    f"{recent_mean:.2f}, previous average "
                    f"{previous_mean:.2f}."
                )

        if not anomaly:
            return None

        incident = Incident(
            event_id=event.event_id,
            device_id=event.device_id,
            metric=event.metric,
            value=value,
            severity=severity,
            message=message,
            detected_at=datetime.now(timezone.utc),
        )

        self.incidents.appendleft(incident)
        return incident

    def recent_incidents(self, limit: int = 100) -> list[Incident]:
        return list(self.incidents)[:limit]

    def get_incident(self, incident_id: str) -> Incident | None:
        for incident in self.incidents:
            if incident.incident_id == incident_id:
                return incident
        return None

    def statistics(self) -> dict[str, Any]:
        total_series = len(self.samples)
        total_samples = sum(len(values) for values in self.samples.values())

        return {
            "tracked_series": total_series,
            "stored_samples": total_samples,
            "total_incidents": len(self.incidents),
            "window_size": self.window_size,
            "z_threshold": self.z_threshold,
            "drift_window": self.drift_window,
        }


detector = AnomalyDetector()
