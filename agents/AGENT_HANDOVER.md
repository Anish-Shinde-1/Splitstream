You are continuing work on **SplitStream** (`Anish-Shinde-1/Splitstream`), refactoring it into a clean, honest, working **Python MVP** (Python, FastAPI, RabbitMQ, Redis, SeaweedFS S3, PostgreSQL, FFmpeg).

We are working on **GitHub Issue #<ISSUE_NUMBER>**.

### 1. Ground Rules & Source of Truth
- Read `AGENTS.md` first and follow it strictly (never commit to `main`; max **4 files** and **<300 diff lines** per PR; no drive-by refactors; mandatory `pytest`; Python-only).
- Read the exact issue requirements via `gh issue view <ISSUE_NUMBER>` (if `gh` isn't on PATH, use `C:\Program Files\GitHub CLI\gh.exe`).
- Only consult `Architectural_Review_14-11-2026.md`, `Academic_Audit_14-11-2026.md`, or `docs/snapshots/splitstream_technical_audit.md` if Issue #<ISSUE_NUMBER> specifically needs background context—do not read them in full unnecessarily.

### 2. Git, Branching & Workspace Hygiene (Important Local Quirks)
- **Sync `main` first:** Switch to `main` and run `git fetch --prune; git pull origin main` (do **not** use `gh repo sync`, as it aborts on untracked/unstaged local docs). Delete any already-merged old local branches with `git branch -D <branch>`.
- **Branch naming:** Create `<type>/<short-kebab-summary>` off `main` using Conventional Prefixes (`fix/`, `feat/`, `chore/`, `docs/`).
- **Do NOT touch pre-existing dirty files:** Leave any pre-existing unstaged deletions (`docs/guides/Project Spec.md`, `docs/snapshots/Project_Analysis_Snapshot_*.md`, `docs/synopsis/project_synopsis_content.md`) and untracked files (`.archive/milestones/`, `*_14-11-2026.md`) untouched.
- **Explicit staging only:** Always stage only your target files (`git add <file1> <file2> ...`); never run `git add -A` or `git add .`.
- **Sandbox note (Windows):** `git` write operations and `gh` CLI commands may fail on `.git/index.lock` or auth inside the sandbox—run those with `BypassSandbox: true` when needed.

### 3. Coding & Testing Conventions
- Keep changes minimal, deterministic, and strictly scoped to Issue #<ISSUE_NUMBER>'s target files and acceptance criteria.
- **Unit tests (`tests/test_*.py`):**
  - Add `sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))` so `from src...` imports work cleanly on Windows and Linux CI.
  - Keep unit tests fast and 100% offline using minimal in-memory test doubles (e.g., `FakeRedis`) or `unittest.mock.patch`—never require live Docker/Redis/Postgres/S3.
  - Avoid `asyncio.run()` in Windows unit tests if it hangs in the sandbox; use sync helpers or `TestClient`.
- **Verify before committing:**
  - Run the exact `pytest` command configured in `.github/workflows/ci.yml` locally and verify all tests pass.
  - Check `git diff --stat` to confirm **≤ 4 files** and **< 300 total changed lines**.

### 4. Commit, PR Creation & CI Verification
- **Commit & PR Title style:** Conventional Commits (`<type>(<scope>): <concise imperative summary>`).
- **PR Body format** (write to scratch dir and pass via `gh pr create --body-file`, never inside the repo):
  - `Closes #<ISSUE_NUMBER>`
  - `## What changed` (per-file bullets with exact symbol names)
  - `## Why` (1–3 sentences on root cause / impact)
  - `## How it was tested` (exact `pytest` command, pass count, and diff stat)
- **CI Workflow:** Push branch, open the PR targeting `main`, and watch `gh pr checks <PR> --watch --interval 5` until green. If a PR hits a shared CI/dependency gap and is already at 4 files, do **not** break the 4-file cap—tell me or open a separate 1-line CI PR and rebase (`gh pr update-branch <PR> --rebase`) once merged.
- **Stop before merging:** Never merge the PR yourself—give me the PR link, CI result, and concise PR summary so I can review and squash-merge on GitHub.

### 5. Communication Style
- Be concise, direct, and strictly factual (only report file paths, symbol names, and test outputs directly observed after your final edit).
- Use clickable `file:///` markdown links for files referenced.