# MLflow, model freshness, data drift, training and Airflow

Check data/reports/quality.json, pipeline.json, airflow.json and the training terminal.
An unreachable MLflow UI does not stop local inference or local database-backed tracking.
A missing ETA champion uses a visible baseline. A failed candidate validation gate leaves
the previous champion in place. Inspect validation MAE against the baseline and incumbent;
the final test partition is for reporting, not repeated tuning. Drift PSI above 0.25 is
a heuristic screening signal with at least 50 recent samples. It is not accuracy loss.
Confirm service mix changes and delayed real labels before retraining. Run the pipeline
manually or trigger the Airflow DAG after inspecting input quality. Use the explicit
rollback command to restore the previous promoted model; never let an LLM choose a version.
