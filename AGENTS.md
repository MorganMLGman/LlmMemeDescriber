# AGENTS.md

This file provides guidance to AI coding agents (Claude Code, Codex, etc.) when working with code in this repository.

## What this is

FastAPI service that pulls meme images/videos from a WebDAV share, describes them with Google Gemini (`PROMPT.txt`, Polish output as JSON), stores metadata in PostgreSQL, and serves a Jinja2 web UI + REST API with Whoosh search, perceptual-hash deduplication and cached thumbnails. Ships as a single Docker image (HTTPS only, port 8443). User-facing docs: `README.md`; full env var list: `docker-compose.example.yml`.

## Commands

Python 3.14, dependencies via uv (`pyproject.toml` declares them, `uv.lock` is authoritative; CI and the Dockerfile use `uv sync --locked`, which fails if the lock is stale). Change a dependency with `uv add <pkg>` / `uv remove <pkg>` / `uv lock --upgrade-package <pkg>`.

```sh
uv sync                                          # creates .venv with dev dependencies
uv run --locked pytest -q                        # all tests, as CI runs them (plain `uv run` silently re-locks); needs docker or TEST_DATABASE_URL, see below
uv run pytest tests/test_search.py -q            # one file
uv run pytest tests/test_search.py::test_name    # one test
uv run pytest --cov=llm_memedescriber            # coverage (.coveragerc omits tests/)
python -m llm_memedescriber.cli create-user|list-users|delete-user   # basic-auth user management
docker build -t llm-meme-describer .
```

There is no linter/formatter config. The production entrypoint is `uvicorn llm_memedescriber.app:app` (see `Dockerfile` CMD), wrapped by `entrypoint.py`, which checks `/data` is writable and generates TLS certs first.

## Architecture

Two cooperating halves live in one process:

- **HTTP side** — `app.py` is a ~25-line assembler: `FastAPI(lifespan=...)`, exception handlers (`errors.py`), middleware (`middleware.py`), static mount, then routers from `routes/` (`ui`, `auth_routes`, `tokens`, `system`, `dedup`, `sharing`, `memes`). Router **include order matters**: `dedup`'s static `/memes/phash-status` etc. must precede `memes`' `/memes/{filename}`. Shared dependencies live in `routes/deps.py` (`require_auth`, `get_engine`, `get_storage`, `get_app_instance`, `audit`, `clean_filename`, the slowapi `limiter`); handlers get the engine/storage via `Depends`, not a global `app`.
- **`lifespan.py`** — the real bootstrap: settings → GPU detection → TLS certs → restore preview cache → `init_db()` → purge `removed`/unsupported memes → `build_storage` + Gemini client → `main.App` → (if `auto_start_worker`) initial sync, Whoosh index rebuild, phash backfill, thumbnail pre-generation, worker thread, hourly token/session cleanup task.
- **`main.py` (`App`)** — the background sync worker thread: scans WebDAV, diffs against the DB, sends new files to Gemini, writes descriptions, recomputes duplicate groups. Not the process entrypoint; `lifespan.py` instantiates it. Shared state (`needs_description`, operation status) is guarded by locks; DB writes go through `_db_operation_with_retry`, which retries transient `OperationalError`s (lost connection, deadlock).

Supporting modules:

- `object_store.py` — the new storage layer: `ObjectStore` interface (`put/get/stream/stat/delete/list/check`) with `LocalObjectStore` (atomic writes, symlink-safe) and `S3ObjectStore` (boto3; any S3-compatible server via `endpoint_url`). Keys are validated relative paths; missing → `FileNotFoundError`, other failures → `StorageError` (an `OSError`). Not wired into the app yet (WebDAV is still used until the storage redesign reaches it). `media_tools.py` — ffmpeg on bytes (frame extraction, mkv→mp4, GPU detection), independent of any storage.
- `storage.py` (`WebDavStorage`, being retired) → `storage_workers.py` (`StorageWorkerPool`: thread pool + semaphore around blocking storage calls) → `storage_helpers.py`.
- `preview_helpers.py` — on-disk thumbnail cache under `/data/cache` with a manifest restored at startup; `deduplication.py` / `dup_helpers.py` — phash + duplicate groups; `search.py` — Whoosh index in `/data/whoosh_index`.
- `auth/` package (import from `llm_memedescriber.auth`; submodules `passwords`, `oidc`, `jwt_manager`, `sessions`, `tokens`, `context`; patch a name in the submodule that uses it, e.g. `auth.tokens.PasswordHasher`) — three mutually exclusive modes (`PUBLIC_MODE`, `OIDC_ENABLED`, `BASIC_AUTH`, validated in `config.Settings`); Argon2id passwords, JWT cookies, API tokens and share tokens (`models.py`), audit log. Every JWT (login cookie or API token) carries a unique `jti` (`JWTManager.create_token`); API tokens are JWTs whose `jti` is stored in `UserToken.token_jti`; `verify_api_token_not_revoked` finds the row by jti and only falls back to Argon2 (that user's rows, then backfills the jti) for tokens issued before the column existed. Share links work the same way: `FileShareToken.token_digest` (SHA-256 of the random token) is the lookup key; only rows without a digest (links issued before migration 004, <= 24 h old) fall back to Argon2 and get it backfilled. Redis is optional (session store).
- `config.py` — `pydantic-settings` `Settings`; secrets also readable from Docker secret files. `constants.py` holds paths (`/data/...`) and tunables. `STORAGE_WORKERS`, `STORAGE_CONCURRENCY`, `PREVIEW_WORKERS` and `SYNC_MAX_RECORDS` are `Settings` fields (the last caps new files added and descriptions generated per sync cycle; unset = unlimited).
- `db.py` — SQLModel + PostgreSQL (psycopg 3, `DATABASE_URL`; `postgresql://` is rewritten to the `+psycopg` driver). `init_db()` runs Alembic (`alembic/versions/`) and nothing else creates tables; a failed migration aborts startup. Every schema change needs a migration (`uv run alembic revision --autogenerate`, then check it); `tests/test_migrations.py` fails when the models and the migrations disagree. Never call `audit()` while a `session_scope` is open: it takes a second pooled connection, and enough concurrent requests doing that would starve the pool (known debt in `routes/`, to be removed when the routes are rewritten). All timestamps are `timestamptz` (`models.UTC_TIMESTAMP`) and come back timezone-aware. `alembic/env.py` honours the URL passed to `run_migrations` (falls back to `DATABASE_URL`).

## Gotchas

- Paths are hardcoded to the container layout: `/data` (DB, certs, cache, index). `PROMPT.txt` is resolved relative to the package, so `app`/`main` import fine outside the container, but `lifespan` still needs a writable `/data` (stub `init_db`, `validate_certificate_files`, etc. in smoke tests).
- The prompt comes from `prompt.load_prompt()`: `/data/prompt.txt` (saved through `POST /api/prompt`) wins over the baked `PROMPT.txt`, read on every generation.
- `routes/deps.require_auth` accepts, in order: cookie (Basic-mode JWT cookie / OIDC session), API-token Bearer (`_user_from_bearer`, Basic and OIDC modes; Public mode has no tokens), Basic Authorization header (Basic mode).
- CSRF: `routes/deps.verify_csrf` is a router-level dependency. State-changing requests that a valid login cookie authenticates need `X-CSRF-Token` = HMAC(`csrf_secret`, cookies), even when an Authorization header is also sent; cookie-less (Bearer/Basic-header) requests, stale cookies, public mode and `/auth/basic-login` are exempt. `static/csrf.js` (loaded by `base.html`) adds the header to every same-origin `fetch`. The `fastapi-csrf-protect` package is no longer used or listed.
- Search index (Whoosh, `search.py`): kept in step with the DB at every change point (worker saves a description, sync adds/removes/restores files, DELETE, merge duplicates, mkv→mp4 rename, PATCH, force-description). Writers are serialised by `search._write_lock` because the worker describes files in several threads; index failures are logged, never raised. Index entries are snapshotted (plain dicts) before the lock is taken, and `rebuild_index` reads the DB before taking it, so the lock is never held while waiting for a DB connection. Known gap: a meme deleted by one thread while another thread, which had already committed an update to it, waits for the lock gets re-added as a stale entry until the startup `rebuild_index` (the safety net) runs; ids cannot be tombstoned because SQLite may reuse them.
- `MAX_GENERATION_ATTEMPTS`: the worker stops retrying a file once `Meme.attempts` reaches it (sync result key `exhausted`); `POST /memes/{filename}/force-description` resets the counter. Rate-limit (429) failures do not count as attempts. `attempts` counts failures only (a success does not). Undescribed mkv files are converted by `_process_single_meme` (one attempt per cycle); `transcode_existing_mkvs` only handles described ones. A converted, not-yet-described file gets a fresh budget. `force-description` on an .mkv converts it first (`App.transcode_and_replace_mkv`), then describes the resulting .mp4. The UI shows exhausted files as "Failed".
- Exceptions: a broad `except Exception` belongs only at a boundary (route turning a failure into 500, worker loop, best-effort index/cache/cleanup that logs and carries on). Everywhere else catch the specific error (`SQLAlchemyError`, `OSError`, `RedisError`, Argon2 `VerificationError`), so a bug is not mistaken for an expected failure; test doubles must raise what the real dependency raises (e.g. `IOError` from storage), not `RuntimeError`.
- Preview thumbnails are cached under an MD5 of the filename (`preview_helpers.get_cache_path`); use that function, not a second hash.
- `tests/_helpers.py` has an `app_client(**env)` fixture factory for HTTP-level tests of the real app (no lifespan, fresh Postgres database, settings/auth singletons reset).
- Object store tests (`tests/test_object_store.py`) run one contract against the local store and S3 via moto; a change to `S3ObjectStore` should also be tried against a real S3-compatible server once (moto does not reproduce addressing style, multipart or auth behaviour).
- Tests run on real PostgreSQL: the session fixture `pg_server` uses `TEST_DATABASE_URL` (CI service container) or starts a throwaway `postgres:17-alpine` docker container; it migrates a template database once and every test gets a cheap copy (`make_engine()`, `db_engine`, `db_session`, `make_database(migrated=False)` for migration tests). Fixture images live in `tests/data/`; `conftest.py` regenerates missing ones.
- Code style in the repo: 2-space indent in `entrypoint.py`/`healthcheck.py`, 4-space inside the package.
