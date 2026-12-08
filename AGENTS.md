# SplitStream Agent & Contributor Guidelines

All contributors and coding agents working on **SplitStream** must follow these guardrails strictly.

## Workflow & PR Rules (Mandatory)

1. **Never commit directly to `main`.**
   - Always branch off `main` using a prefixed branch name (`feat/`, `fix/`, `chore/`, `docs/`).
2. **Small, Atomic PRs only.**
   - Maximum **4 files touched** and **under 200 lines of diff** per PR.
   - If a GitHub Issue is larger, split it into smaller issues and PRs.
3. **No drive-by refactors.**
   - Only modify code directly related to the assigned GitHub Issue.
4. **Tests are mandatory.**
   - Every bug fix or feature must include a passing `pytest` test.
   - Run `pytest` locally and show the output before finishing.
5. **PR Summary required.**
   - End every task with a short PR description containing:
     - `Closes #<issue>`
     - **What changed**
     - **Why**
     - **How it was tested**

## MVP Scope Guardrails

- **Python-only:** Do not introduce new languages or new infrastructure unless core to the MVP and explicitly approved.
- **Existing stack:** Stick to Python, FastAPI, RabbitMQ, Redis, SeaweedFS (S3), PostgreSQL, and FFmpeg.
- **Prioritize simplicity and academic honesty:** Prefer clean, deterministic, testable code aligned with verified measurements over synthetic heuristics or unimplemented claims.
