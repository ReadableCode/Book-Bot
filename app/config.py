"""Runtime configuration.

One backend, no modes. Data goes through the shared PostgREST deployment;
logins are verified in-process by the postgrest-auth library against
book_bot.users over the superuser connection (app/db.py).

POSTGREST_URL and JWT_SECRET are required: a missing or misspelled one
raises here, at import, rather than degrading to something that accepts
writes nobody will ever see. Local development points at the real
deployment, which is the documented approach for the rest of the fleet.
"""

import json
import os

from dotenv import load_dotenv

load_dotenv()

POSTGREST_URL = os.environ.get("POSTGREST_URL", "").rstrip("/")
if not POSTGREST_URL:
    raise RuntimeError(
        "POSTGREST_URL must be set — Book-Bot has no local fallback store. "
        "Point it at the shared deployment (https://pgrest.tinkernet.me).")

APP_SCHEMA = os.environ.get("APP_SCHEMA", "book_bot")

# Must match PostgREST's secret: logins sign their tokens with it, and the
# backend verifies the tokens it forwards. POSTGREST_JWT_SECRET is the name that secret has
# in personal_credentials/personal.env (the repo's .env symlink), so accept
# it as a fallback.
JWT_SECRET = os.environ.get("JWT_SECRET") or os.environ.get("POSTGREST_JWT_SECRET", "")
if not JWT_SECRET:
    raise RuntimeError("JWT_SECRET (or POSTGREST_JWT_SECRET) must be set")

# self-signup (open by default now that the app owns its own login
# hardening; set SIGNUP_ENABLED=false to go invite-only via create_user.py)
SIGNUP_ENABLED = os.environ.get("SIGNUP_ENABLED", "true").strip().lower() not in ("0", "false", "no")

GOOGLE_BOOKS_API_KEY = os.environ.get("GOOGLE_BOOKS_API_KEY") or None

# Service account with the Books API enabled on its project. Anonymous
# Books API calls are quota-blocked (429) these days, so authenticated
# requests are the only reliable path. Same GOOGLE_SERVICE_ACCOUNT JSON
# blob the other repos' google_tools.py uses from personal.env.
_sa_raw = os.environ.get("GOOGLE_SERVICE_ACCOUNT")
try:
    GOOGLE_SERVICE_ACCOUNT_INFO = json.loads(_sa_raw) if _sa_raw else None
except ValueError:
    GOOGLE_SERVICE_ACCOUNT_INFO = None

HTTP_TIMEOUT = 10

# Shelf photos: Claude reads the spines through the Claude Code CLI that
# ships in the claude-agent-sdk wheel, signed in with the host's Claude
# subscription (CLAUDE_CODE_OAUTH_TOKEN from `claude setup-token`, or a
# machine where `claude` is already signed in). Without either, a photo
# fails with Claude's sign-in error; nothing else depends on it.
SHELF_MODEL = os.environ.get("SHELF_MODEL", "claude-opus-5-5")
SHELF_EFFORT = os.environ.get("SHELF_EFFORT", "low")
# Each photo spends the host's Claude subscription and signup is open, so
# shelf photos are for the usernames listed here only (comma separated).
# Unset means nobody. BOOK_BOT_SHELF_PHOTO_USERS is its name in
# personal.env (the repo's .env symlink), which several apps share.
_shelf_users = os.environ.get("SHELF_PHOTO_USERS") or os.environ.get("BOOK_BOT_SHELF_PHOTO_USERS", "")
SHELF_PHOTO_USERS = {name.strip() for name in _shelf_users.split(",") if name.strip()}
