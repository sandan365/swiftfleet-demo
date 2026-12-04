# API unavailable and telemetry anomaly

Check that the API is running and port 8000 is reachable. Review its JSON logs and
the process memory shown in the dashboard. Stop optional Airflow, monitoring or Ollama
processes if the PC is swapping. The anomaly detector is trained on synthetic normal
telemetry; a negative score means unfamiliar observations, not a confirmed root cause.
Compare queue age, admission responses, broker health and CPU. Keep LLM explanations
read-only. Do not restart services, run shell commands or alter models automatically.
