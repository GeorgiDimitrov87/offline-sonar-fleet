"""Chaos tests for NanoT Sonar Fleet resilience validation.

These tests inject infrastructure failures into a running Kubernetes cluster
to verify recovery behavior:
- Broker outage: kill Mosquitto pod, verify buffering, verify recovery < 60s
- Device crash: kill simulator pod, verify Kubernetes restarts it
- TSDB outage: kill VictoriaMetrics pod, verify processing buffers and flushes

Requirements: 8.1, 8.2, 8.3, 8.4, 8.5, 14.3
"""
