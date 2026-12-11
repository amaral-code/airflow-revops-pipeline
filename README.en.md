# RevOps pipeline with Airflow · NovaTech

[![CI](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/ci.yml) [![Release](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/release.yml/badge.svg)](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/release.yml)

[Português](README.md)

Daily RevOps pipeline for NovaTech, a fictional B2B SaaS (synthetic data), orchestrated with **Apache Airflow 3.4**: extract the previous day, check volume, load, build the [dbt warehouse](https://github.com/amaral-code/dbt-novatech-warehouse) layer by layer, check MRR and email a summary. Project 08 of a series.

## Explain it in 1 minute

1. **Problem:** a scheduled script works until the day the database goes down, a file arrives half-written, or someone runs it twice. Then a wrong number reaches the dashboard, or the email arrives twice.
2. **Decision:** Airflow 3.4 with 8 tasks. Infrastructure failures retry with growing backoff; bad data stops at once and alerts.
3. **Engineering:**
   - the load runs in one transaction;
   - volume and MRR are checked **before** publishing;
   - `max_active_runs=1` and one email per day;
   - project 07's dbt is pinned and runs in its own environment;
   - everything starts with one `docker compose up`.
4. **Proof:** 5 situations on a real Airflow (database down, half-written file, the same day twice) and 11 tests, including going back in time.
5. **What went wrong:**
   - The MRR check caught the jump, but it ran after the star schema was built. With a third of subscriptions cancelled in one day, the dashboard already showed **R$ 565,395 instead of R$ 832,766**.
   - Text in the MRR column was treated as the database being down: 3 retries and 14 minutes before the alert.

## Details

Infrastructure failures retry with backoff; bad data stops at once with one alert. **What went wrong:** the MRR check caught a jump, but ran after the star schema was rebuilt, so with a third of active subscriptions cancelled in one day the dashboard already showed R$ 565,395 instead of R$ 832,766. And text in the MRR column was treated as the database being down (3 retries, 14 minutes, then the alert). The MRR check now reads the clean layer before the star is built, and PostgreSQL data errors are classified as bad data. Decisions and alternatives in `docs/decisoes.md`, incident steps in `docs/runbook.md`.

## Result

Five situations were exercised on a real Airflow: scheduled run, manual run, the same day twice (no duplicate email), a truncated table (stopped before load, one alert, no retry) and the warehouse down (retried, finished, no false alarm). Going back in time rebuilds the incremental fact and gives the same numbers. Infrastructure failures are retried with exponential backoff; bad data is not. `docker compose up` brings everything, with a local mailbox.

## License

MIT
