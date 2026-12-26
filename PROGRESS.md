# FinFlow Progress

- **Current Milestone:** M1 — Foundation & Synthetic Dataset
- **Status:** Completed
- **Money Invariant:** Store monetary amounts as integer paise (`int` / `BIGINT`), never floats.

## Checklist
- [x] Repo initialized with `.gitignore` and `.env.example`
- [x] `pyproject.toml`, `PROGRESS.md`, and `README.md` populated
- [x] Pydantic contracts for payments, refunds, and settlements
- [x] Deterministic `scripts/generate_data.py` with anomaly manifest
- [x] Unit tests passing with `pytest` and `ruff check .`

## Decisions Log
- 2026-12-26: Scoped M1 strictly to contracts and synthetic CSV/manifest generation; deferring PostgreSQL, Airflow, and Streamlit to later milestones.