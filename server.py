import base64
import binascii
import hmac
import html
import json
import logging
import mimetypes
import os
import re
import secrets
import string
import struct
import time
from datetime import datetime, date, timezone
from functools import wraps
from datetime import timedelta
from zoneinfo import ZoneInfo
from urllib.error import URLError
from urllib.parse import quote
from urllib.request import Request, urlopen
from flask import Flask, Response, abort, request, jsonify, redirect, send_from_directory, session, g, has_request_context
import validation
import full_accountability
import quick_add
import quick_mark
from werkzeug.security import generate_password_hash
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.exceptions import HTTPException
import jwt
from jwt import PyJWKClient
from jwt.exceptions import PyJWKClientConnectionError
import psycopg
from psycopg.rows import dict_row
import stripe

import billing_rules
import duty_rotation

app = Flask(__name__, static_folder=None)
# The marketing screenshots are .webp, which the stdlib table on older
# systems does not know: they went out as application/octet-stream.
mimetypes.add_type('image/webp', '.webp')
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)
app.secret_key = os.environ.get('SECRET_KEY', 'platoon-tracker-change-in-production')
app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'
app.config['SESSION_COOKIE_HTTPONLY'] = True
app.config['SESSION_COOKIE_SECURE'] = os.environ.get('HTTPS', 'false').lower() == 'true'
app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(hours=12)
app.config['SESSION_PERMANENT'] = True

DATABASE_URL = os.environ['DATABASE_URL']
# init_db() creates tables, so it connects as the owner. Everything else uses
# the unprivileged role — see scripts/pg-roles.sql, added in Task 6.
MIGRATION_DATABASE_URL = os.environ.get('MIGRATION_DATABASE_URL', DATABASE_URL)

# Arbitrary fixed key for the session-level advisory lock init_db() takes on
# its own connection, so concurrent gunicorn workers serialize the schema
# work instead of racing CREATE TABLE IF NOT EXISTS / ALTER TABLE against
# each other. Any 64-bit int works; it just has to be the same one every call.
INIT_DB_LOCK_KEY = 84120041902231

from psycopg_pool import ConnectionPool

# gunicorn runs -w 2, so each worker keeps a small pool of its own.
_pool = ConnectionPool(DATABASE_URL, min_size=1, max_size=4, open=False,
                       kwargs={'row_factory': dict_row})

APP_ENV = os.environ.get('APP_ENV', 'production')
PLACEHOLDER_PASSWORD_HASH = 'clerk-managed'


def _parse_csv_env(name):
    return [item.strip() for item in os.environ.get(name, '').split(',') if item.strip()]


def _decode_clerk_publishable_key(publishable_key):
    try:
        encoded = publishable_key.split('_', 2)[-1].split('$', 1)[0]
        encoded += '=' * (-len(encoded) % 4)
        return base64.urlsafe_b64decode(encoded).decode('utf-8')
    except Exception:
        return ''


CLERK_PUBLISHABLE_KEY = os.environ.get('CLERK_PUBLISHABLE_KEY', '').strip()
CLERK_FRONTEND_API_URL = os.environ.get('CLERK_FRONTEND_API_URL', '').strip() or _decode_clerk_publishable_key(CLERK_PUBLISHABLE_KEY)
CLERK_JWKS_URL = f'{CLERK_FRONTEND_API_URL.rstrip("/")}/.well-known/jwks.json' if CLERK_FRONTEND_API_URL else ''
CLERK_AUTHORIZED_PARTIES = _parse_csv_env('CLERK_AUTHORIZED_PARTIES')
CLERK_ENABLED = bool(CLERK_PUBLISHABLE_KEY and CLERK_JWKS_URL)
# lifespan: the default refetches Clerk's key set every 5 minutes, so any DNS or
# network blip had ~288 chances a day to land on a refetch and 401 everyone. A
# rotated key still refreshes immediately, because PyJWKClient refetches on a
# kid miss. timeout: the 30s default would park a sync gunicorn worker.
_JWKS_CLIENT = PyJWKClient(CLERK_JWKS_URL, lifespan=3600, timeout=5) if CLERK_ENABLED else None
_JWKS_LAST_GOOD = None
CLERK_UNREACHABLE = 'Sign-in is temporarily unavailable — could not reach Clerk. Try again in a moment.'

# ── The platform operator ──
# One person runs this instance, and /api/admin/* is theirs: read-only, across
# every tenant. The grant is an email address, and the only trustworthy source
# for one is Clerk itself. `users.email` is written from the /api/auth/sync
# request BODY, so it is the caller's own claim about themselves and can never
# be more than a hint; the session JWT carries `sub` and no email (this
# instance uses Clerk's default token, which has no email claim), so the
# address is fetched from Clerk's Backend API keyed on that `sub`.
# Set PLATFORM_ADMIN_EMAILS to an empty string to turn the dashboard off.
PLATFORM_ADMIN_EMAILS = frozenset(
    e.strip().lower() for e in
    os.environ.get('PLATFORM_ADMIN_EMAILS', 'jonathon.carr5@gmail.com').split(',') if e.strip())
CLERK_SECRET_KEY = os.environ.get('CLERK_SECRET_KEY', '').strip()
CLERK_API_USERS = 'https://api.clerk.com/v1/users/'
CLERK_API_TIMEOUT = 3
PLATFORM_ADMIN_TTL_SECONDS = 300
# A failure gets its own, much shorter TTL. It has to be cached at all because
# gunicorn runs two SYNC workers and this lookup blocks: with Clerk's API
# unreachable but sessions still valid on the stale-key fallback, one browser
# polling /api/me would park a worker per request, and two in flight is the
# whole app down for every tenant — which anyone can aim on purpose by putting
# the operator's address in their own users.email. But it is cached as
# UNKNOWN, never as a refusal: a five-minute negative would outlive the outage
# that caused it, and it must never be cached as a grant.
PLATFORM_ADMIN_FAIL_TTL_SECONDS = 30
# {clerk_user_id: (expires_at_monotonic, True | False | UNKNOWN)}. Per worker
# process, so a restart simply re-asks. Never keyed on anything the caller typed.
PLATFORM_ADMIN_UNKNOWN = None
_PLATFORM_ADMIN_CACHE = {}

# ── Billing ──
# One Stripe mode per process. Dev runs `test`, production `live`; the key
# and webhook secret are read for that mode only. No key means billing is
# OFF for this instance — every account is complimentary — because a lock
# nobody can pay their way out of is a trap, and CI has no key.
BILLING_DEFAULT_ON = os.environ.get('BILLING_DEFAULT', 'on').strip().lower() == 'on'
STRIPE_MODE = os.environ.get('STRIPE_MODE', 'test').strip().lower()
if STRIPE_MODE not in ('test', 'live'):
    raise SystemExit(f'STRIPE_MODE must be test or live, not {STRIPE_MODE!r}')
STRIPE_SECRET_KEY = os.environ.get(f'STRIPE_{STRIPE_MODE.upper()}_SECRET_KEY', '').strip()
STRIPE_WEBHOOK_SECRET = os.environ.get(f'STRIPE_{STRIPE_MODE.upper()}_WEBHOOK_SECRET', '').strip()
STRIPE_ENABLED = bool(STRIPE_SECRET_KEY)
# Both or neither. A key with no webhook secret charges cards while every
# delivery is answered 503, so the app never learns what it sold: an account
# pays and stays locked, a cancellation never lands. Taking money that cannot
# be reconciled is worse than not booting.
if STRIPE_ENABLED and not STRIPE_WEBHOOK_SECRET:
    raise SystemExit(f'STRIPE_{STRIPE_MODE.upper()}_WEBHOOK_SECRET is required whenever '
                     f'STRIPE_{STRIPE_MODE.upper()}_SECRET_KEY is set: without it cards are '
                     'charged and every Stripe webhook delivery is refused.')
STRIPE_TIMEOUT = 5
PRICE_LOOKUP_KEYS = ('platoon_leader_monthly', 'platoon_leader_annual')
# The ways out of a lock. Everything else under /api/ answers 402 to a locked
# account. /api/me is exact; the rest are prefixes.
BILLING_EXEMPT_PREFIXES = ('/api/auth/', '/api/billing/', '/api/admin/')
WEBHOOK_MAX_BYTES = 64 * 1024
if STRIPE_ENABLED:
    stripe.api_key = STRIPE_SECRET_KEY
    # gunicorn runs two SYNC workers: a hung call to Stripe parks one, and a
    # retry parks it twice as long. Short timeout, no retries.
    stripe.default_http_client = stripe.RequestsClient(timeout=STRIPE_TIMEOUT)
    stripe.max_network_retries = 0
else:
    logging.getLogger(__name__).warning(
        'STRIPE_%s_SECRET_KEY is not set: billing is off, every account is complimentary', STRIPE_MODE.upper())

# The duty day belongs to the unit, not to the server or the viewer. prodsrv02
# runs UTC, so date.today() rolled over at 1900 local and marked people away for
# a course starting the next morning. Every "what day is it" question goes
# through app_today(); nothing reads date.today() directly.
#
# The zone belongs to one ROOT, not to the process: every unit in a tenant
# shares a duty day, so it is stored once per root (unit_id IS NULL) and read
# once per request into g.tz by whatever declares the tenant. Outside a request
# there is no tenant to ask, so FALLBACK_TZ stands in.
FALLBACK_TZ = os.environ.get('PLATOON_TZ', 'America/Chicago')
TIMEZONE_KEY = 'org_timezone'


def validate_timezone(name):
    """The normalised zone name, or ValueError. Changes nothing."""
    # A JSON body can carry a number or a list here; that is a bad zone, not a 500.
    name = name.strip() if isinstance(name, str) else ''
    try:
        return name, ZoneInfo(name)
    except Exception:
        raise ValueError(f'{name!r} is not a known timezone')


# A bad PLATOON_TZ is a boot failure, not a 500 on every request that asks the
# time. The old module-level ZoneInfo(FALLBACK_TZ) caught it here; keep that.
validate_timezone(FALLBACK_TZ)


def _tenant_timezone(conn, root_id):
    """The stored zone for a root, falling back rather than failing: a bad
    stored value must never take the app down."""
    row = conn.execute(
        'SELECT value FROM settings WHERE root_id = %s AND unit_id IS NULL AND key = %s',
        (root_id, TIMEZONE_KEY)).fetchone()
    if row and row['value']:
        try:
            return validate_timezone(row['value'])[0]
        except ValueError:
            app.logger.warning('Stored timezone %r for root %s is not valid; using %s',
                               row['value'], root_id, FALLBACK_TZ)
    return FALLBACK_TZ


def app_timezone():
    """The signed-in organization's timezone name inside a request; the
    fallback outside one (init_db, tests' fixtures, the CLI scripts)."""
    if has_request_context() and getattr(g, 'tz', None):
        return g.tz
    return FALLBACK_TZ


def app_now():
    # ZoneInfo caches its instances, so ZoneInfo(name) per call is a dict
    # lookup, not a file read -- no module-level handle needed.
    return datetime.now(ZoneInfo(app_timezone()))


def app_today():
    return app_now().date().isoformat()


def app_stamp():
    """Wall-clock timestamp for stored rows, in the unit's timezone."""
    return app_now().strftime('%Y-%m-%d %H:%M:%S')


# 'late' and 'excused' are same-day states in practice, but they are absences
# like any other: a reason in notes, a date window, and a row in the soldier's
# history. Riding the existing lifecycle means they complete themselves
# overnight and show up in reports and availability without special cases.
ABSENCE_STATUSES = ('tdy', 'leave', 'pass', 'other', 'ftr', 'late', 'excused')

# ── TDY picklists ──────────────────────────────────────────────────────────
# One `settings` row per unit (keys tdy_schools / tdy_locations, scoped by
# root_id + unit_id) holding a JSON array, seeded empty when the unit is
# created and owned from there on by the TDY Lists page.
TDY_LIST_MAX_ITEMS = 300
TDY_LIST_MAX_LEN = 80

# Report history: generated reports were per-device localStorage; now server-side
# so every device sees the same record. Capped per unit so it cannot grow forever.
REPORT_HISTORY_MAX = 200


def _clean_tdy_list(values):
    """Trim, drop blanks, cap length, and dedupe case-insensitively."""
    if not isinstance(values, list):
        raise ValueError('Expected a list of strings.')
    seen, out = set(), []
    for value in values[:TDY_LIST_MAX_ITEMS]:
        if not isinstance(value, str):
            raise ValueError('List entries must be strings.')
        item = ' '.join(value.split())[:TDY_LIST_MAX_LEN]
        if item and item.lower() not in seen:
            seen.add(item.lower())
            out.append(item)
    return out


def _get_tdy_list(conn, kind, unit_id):
    row = conn.execute('SELECT value FROM settings WHERE unit_id = %s AND key = %s',
                       (unit_id, f'tdy_{kind}')).fetchone()
    if not row:
        return []
    try:
        return _clean_tdy_list(json.loads(row['value']))
    except (ValueError, TypeError):
        return []


def get_db():
    """The connection for this request.

    One connection per request, not per call. A1 sets a session variable on it
    for row-level security, which only works if every statement in a request
    runs on the same connection. Outside a request context — init_db() at
    import, the CLI scripts, the tests — this hands back a fresh plain
    connection that the caller closes itself; it is not drawn from the pool
    because those callers own their connection's lifecycle and call .close()
    on it directly, which would leak a pooled connection instead of returning
    it.
    """
    if has_request_context():
        _pool.open()
        if not hasattr(g, 'db'):
            g.db = _pool.getconn()
        return g.db
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


# ── Tenancy ──
# Every request runs inside one transaction on one connection (A0). The tenant
# is declared on that transaction with a transaction-local GUC, which is what
# the RLS policies in sql/rls.sql compare against. set_config(..., true) is
# SET LOCAL with a bound parameter; it dies with the transaction, so a pooled
# connection cannot carry one tenant into the next request.

UNIT_KINDS = ('company', 'platoon', 'squad', 'team', 'section', 'detachment', 'flight', 'crew')
ROLES = ('owner', 'leader')


def set_tenant(conn, root_id):
    """Declare (or, with root_id None, explicitly withdraw) this transaction's tenant.

    None is NOT tenant 0. 0 is an ordinary value a row can hold —
    auth_create_root_unit inserts root_id = 0 transiently — so parking every
    unattached user on it would hand them one shared, writable tenant across
    organizations. An unattached user declares the empty string, which NULLIF
    folds to NULL in the policies: they see nothing and can write nothing.
    Setting '' rather than skipping the call also clears a value an earlier
    statement on this connection may have set.
    """
    conn.execute("SELECT set_config('app.root_id', %s, true)",
                 ('' if root_id is None else str(int(root_id)),))


def subtree_ids(conn, unit_id):
    """Every unit id at or below unit_id (the tree is the truth; root_id is a cache)."""
    if unit_id is None:
        return set()
    rows = conn.execute('''
        WITH RECURSIVE sub AS (
            SELECT id FROM units WHERE id = %s
            UNION ALL
            SELECT u.id FROM units u JOIN sub ON u.parent_id = sub.id
        ) SELECT id FROM sub
    ''', (unit_id,)).fetchall()
    return {r['id'] for r in rows}


def current_subtree():
    if not hasattr(g, 'subtree'):
        user = getattr(g, 'current_user', None)
        g.subtree = subtree_ids(get_db(), user['unit_id']) if user else set()
    return g.subtree


def can_access(unit_id):
    """The interior doors: is unit_id inside the signed-in user's subtree?"""
    try:
        return int(unit_id) in current_subtree()
    except (TypeError, ValueError):
        return False


def is_owner(user):
    return bool(user) and user.get('role') == 'owner' and user.get('is_active', True)


# Client routes that are not a unit. parseAppRoute() in index.html looks a
# slug up before it considers anything else, so a unit that took one of these
# would either shadow the page or — if the page wins — be unreachable itself.
# Reserving the slug rather than refusing the NAME keeps "Admin" a legal thing
# to call a section; only the URL moves aside.
RESERVED_SLUGS = ('admin',)


def slugify(name):
    s = re.sub(r'[^a-z0-9]+', '-', (name or '').lower()).strip('-')
    if s in RESERVED_SLUGS:
        return f'{s}-unit'
    return s or 'unit'


def unique_slug(conn, root_id, name):
    base = slugify(name)
    slug, n = base, 1
    while conn.execute('SELECT 1 FROM units WHERE root_id = %s AND slug = %s', (root_id, slug)).fetchone():
        n += 1
        slug = f'{base}-{n}'
    return slug


def _root():
    return g.current_user['root_id']


def _unit_scope(raw):
    """(unit_id, ids of its subtree) for a ?unit= / body unit_id the caller may
    see, else None. A unit's roster is its whole subtree: a company view is
    the company, a platoon view is the platoon and its squads."""
    try:
        unit_id = int(raw)
    except (TypeError, ValueError):
        return None
    if not can_access(unit_id):
        return None
    return unit_id, subtree_ids(get_db(), unit_id)


def _person_or_none(conn, person_id, *, for_update=False):
    """The soldier's scoping row, or None if it does not exist *from here*
    (another tenant's soldier is a 404 by RLS, never a 403)."""
    return conn.execute(
        'SELECT id, rank, last, first, status, present_date, unit_id, root_id FROM personnel WHERE id = %s'
        + (' FOR UPDATE' if for_update else ''), (person_id,)
    ).fetchone()


def _columns(cur, table):
    """Column names for a table in the current schema.

    Replaces the old SQLite table-info pragma, which is the shape the ad-hoc
    ALTER migrations below were written against.
    """
    cur.execute(
        'SELECT column_name FROM information_schema.columns '
        'WHERE table_schema = current_schema() AND table_name = %s', (table,))
    return [r['column_name'] for r in cur.fetchall()]


def init_db():
    conn = psycopg.connect(MIGRATION_DATABASE_URL, row_factory=dict_row)
    cur = conn.cursor()
    # Guard the whole body with a session-level advisory lock: gunicorn's
    # workers import this module (and so call init_db()) concurrently, and
    # Postgres's CREATE TABLE IF NOT EXISTS is not safe against concurrent DDL
    # (SQLite never hit this — one file, one writer). One worker does the
    # schema work; the rest block here and find it already done.
    cur.execute('SELECT pg_advisory_lock(%s)', (INIT_DB_LOCK_KEY,))
    try:
        cur.execute('''
            CREATE TABLE IF NOT EXISTS personnel (
                id           INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                rank         TEXT,
                last         TEXT,
                first        TEXT,
                status       TEXT DEFAULT 'present',
                notes        TEXT DEFAULT '',
                from_date    TEXT DEFAULT '',
                to_date      TEXT DEFAULT '',
                present_date TEXT DEFAULT '',
                no_formation BOOLEAN NOT NULL DEFAULT false,
                unit_id      INTEGER NOT NULL,
                root_id      INTEGER NOT NULL
            )
        ''')

        cur.execute('''
            CREATE TABLE IF NOT EXISTS settings (
                root_id INTEGER NOT NULL,
                unit_id INTEGER,
                key     TEXT NOT NULL,
                value   TEXT
            )
        ''')

        cur.execute('''
            CREATE TABLE IF NOT EXISTS users (
                id            INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                username      TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                clerk_user_id TEXT DEFAULT '',
                email         TEXT DEFAULT '',
                full_name     TEXT DEFAULT '',
                unit_id       INTEGER,
                role          TEXT NOT NULL DEFAULT 'leader',
                is_active     BOOLEAN NOT NULL DEFAULT true,
                root_id       INTEGER
            )
        ''')

        cur.execute('''
            CREATE TABLE IF NOT EXISTS audit_log (
                id        INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                timestamp TEXT DEFAULT (to_char(now(), 'YYYY-MM-DD HH24:MI:SS')),
                user_id   INTEGER DEFAULT 0,
                username  TEXT DEFAULT '',
                action    TEXT DEFAULT '',
                details   TEXT DEFAULT '',
                unit_id   INTEGER,
                root_id   INTEGER NOT NULL
            )
        ''')

        cur.execute('''
            CREATE TABLE IF NOT EXISTS duty_roster (
                id        INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                date      TEXT NOT NULL,
                unit_id   INTEGER NOT NULL,
                root_id   INTEGER NOT NULL,
                duty_type TEXT NOT NULL DEFAULT 'CQ',
                person_id INTEGER,
                rank      TEXT DEFAULT '',
                last      TEXT DEFAULT '',
                first     TEXT DEFAULT '',
                notes     TEXT DEFAULT ''
            )
        ''')

        cur.execute('''
            CREATE TABLE IF NOT EXISTS scheduled_events (
                id         INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                person_id  INTEGER NOT NULL,
                unit_id    INTEGER NOT NULL,
                root_id    INTEGER NOT NULL,
                status     TEXT NOT NULL,
                from_date  TEXT DEFAULT '',
                to_date    TEXT DEFAULT '',
                notes      TEXT DEFAULT '',
                created_at TEXT DEFAULT (to_char(now(), 'YYYY-MM-DD HH24:MI:SS')),
                state      TEXT DEFAULT 'scheduled',
                series_id  TEXT,
                FOREIGN KEY(person_id) REFERENCES personnel(id) ON DELETE CASCADE
            )
        ''')

        cur.execute('''
            CREATE TABLE IF NOT EXISTS personnel_profile (
                person_id         INTEGER PRIMARY KEY,
                root_id           INTEGER NOT NULL,
                phone             TEXT DEFAULT '',
                email             TEXT DEFAULT '',
                address           TEXT DEFAULT '',
                address_street    TEXT DEFAULT '',
                address_street2   TEXT DEFAULT '',
                address_city      TEXT DEFAULT '',
                address_state     TEXT DEFAULT '',
                address_zip       TEXT DEFAULT '',
                emergency_name    TEXT DEFAULT '',
                emergency_phone   TEXT DEFAULT '',
                spouse_dependents TEXT DEFAULT '',
                next_of_kin       TEXT DEFAULT '',
                dod_id            TEXT DEFAULT '',
                date_of_rank      TEXT DEFAULT '',
                mos               TEXT DEFAULT '',
                clearance         TEXT DEFAULT '',
                ets_date          TEXT DEFAULT '',
                section           TEXT DEFAULT '',
                profile_notes     TEXT DEFAULT '',
                flags             TEXT DEFAULT '',
                medical_date      TEXT DEFAULT '',
                dental_date       TEXT DEFAULT '',
                weapons_qual      TEXT DEFAULT '',
                FOREIGN KEY(person_id) REFERENCES personnel(id) ON DELETE CASCADE
            )
        ''')

        cur.execute('''
            CREATE TABLE IF NOT EXISTS invites (
                token       TEXT PRIMARY KEY,
                label       TEXT DEFAULT '',
                unit_id     INTEGER NOT NULL,
                role        TEXT NOT NULL DEFAULT 'leader',
                root_id     INTEGER NOT NULL,
                created_by  TEXT DEFAULT '',
                created_at  TEXT DEFAULT (to_char(now(), 'YYYY-MM-DD HH24:MI:SS')),
                expires_at  TEXT DEFAULT '',
                accepted_at TEXT DEFAULT '',
                accepted_by TEXT DEFAULT ''
            )
        ''')

        # ── Billing (see docs/superpowers/specs/2026-09-17-stripe-billing-design.md) ──
        # One row per leader account, created lazily at the first attached
        # sign-in. Tenant data: root_id + the same RLS policy as everything
        # else. The Stripe columns mirror Stripe's own words and are written
        # only by billing_apply_stripe() from the webhook; the trial stamps and
        # billing_mode are ours. Billing time is UTC (timestamptz), not the
        # duty day.
        cur.execute('''
            CREATE TABLE IF NOT EXISTS subscriptions (
                user_id                 INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
                root_id                 INTEGER NOT NULL,
                billing_mode            TEXT NOT NULL DEFAULT 'default'
                                        CHECK (billing_mode IN ('default', 'comped', 'billed')),
                trial_started_at        TIMESTAMPTZ,
                trial_ends_at           TIMESTAMPTZ,
                extended_at             TIMESTAMPTZ,
                stripe_customer_id      TEXT UNIQUE,
                stripe_subscription_id  TEXT UNIQUE,
                stripe_status           TEXT,
                stripe_price_lookup_key TEXT,
                current_period_end      TIMESTAMPTZ,
                cancel_at_period_end    BOOLEAN NOT NULL DEFAULT false,
                comped_by               TEXT,
                updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        ''')
        # Every webhook delivery id ever accepted, so a replay is a no-op.
        # Not tenant data; only billing_record_event() writes it.
        cur.execute('''
            CREATE TABLE IF NOT EXISTS stripe_events (
                event_id    TEXT PRIMARY KEY,
                received_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        ''')
        # The trial follows the login, not the users row: every trial a Clerk
        # identity has ever had, so a deleted and re-invited account (or one
        # that joins another organization) inherits it instead of starting a
        # fresh one. Not tenant data -- it has to be read across tenants -- so
        # the app role gets no privilege on it at all and reaches it only
        # through billing_trial_get / billing_trial_record (billing_functions.sql).
        cur.execute('''
            CREATE TABLE IF NOT EXISTS trial_ledger (
                clerk_user_id    TEXT PRIMARY KEY CHECK (clerk_user_id <> ''),
                trial_started_at TIMESTAMPTZ NOT NULL,
                trial_ends_at    TIMESTAMPTZ,
                extended_at      TIMESTAMPTZ,
                updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        ''')
        # Default privileges hand every new table to platoon_app; take it back.
        cur.execute('REVOKE ALL ON trial_ledger FROM PUBLIC, platoon_app')
        # Backfill from the rows that exist. DO NOTHING, not a merge: once an
        # identity is in the ledger the app keeps it, and a boot must never be
        # a way to rewrite it (a restored row not yet reconciled at sign-in
        # could otherwise hand the ledger its file's dates).
        cur.execute('''
            INSERT INTO trial_ledger (clerk_user_id, trial_started_at, trial_ends_at, extended_at)
            SELECT DISTINCT ON (u.clerk_user_id) u.clerk_user_id, s.trial_started_at, s.trial_ends_at, s.extended_at
              FROM subscriptions s JOIN users u ON u.id = s.user_id
             WHERE u.clerk_user_id <> '' AND s.trial_started_at IS NOT NULL
             ORDER BY u.clerk_user_id, s.trial_started_at
            ON CONFLICT (clerk_user_id) DO NOTHING
        ''')

        # ── Email notifications ──
        # One row per account that has opted in to anything. Tenant data.
        cur.execute('''
            CREATE TABLE IF NOT EXISTS notification_prefs (
                user_id                INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
                root_id                INTEGER NOT NULL,
                accountability_enabled BOOLEAN NOT NULL DEFAULT false,
                accountability_time    TEXT NOT NULL DEFAULT '09:00',
                digest_enabled         BOOLEAN NOT NULL DEFAULT false,
                digest_time            TEXT NOT NULL DEFAULT '06:00'
            )
        ''')
        # One row per (account, rule, duty day) ever attempted: the claim that
        # makes a send at-most-once whatever the timer does. Not exported.
        cur.execute('''
            CREATE TABLE IF NOT EXISTS notification_sends (
                user_id  INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                root_id  INTEGER NOT NULL,
                rule     TEXT NOT NULL,
                duty_day TEXT NOT NULL,
                sent_at  TEXT NOT NULL,
                result   TEXT NOT NULL DEFAULT 'claimed',
                PRIMARY KEY (user_id, rule, duty_day)
            )
        ''')

        cur.execute('''
            CREATE TABLE IF NOT EXISTS report_history (
                id         INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                unit_id    INTEGER NOT NULL,
                root_id    INTEGER NOT NULL,
                unit_name  TEXT DEFAULT '',
                text       TEXT NOT NULL,
                created_at TEXT DEFAULT (to_char(now(), 'YYYY-MM-DD HH24:MI:SS')),
                created_by TEXT DEFAULT ''
            )
        ''')

        # ── Full accountability (the 100% check) ──
        # A check is a named event over one unit's subtree; its entries are a
        # snapshot of every soldier on it, refreshed while it is open and
        # frozen when it closes. person_id is deliberately not a foreign key:
        # a record that someone was reached outlives the soldier's row.
        cur.execute('''
            CREATE TABLE IF NOT EXISTS accountability_checks (
                id         INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                root_id    INTEGER NOT NULL,
                unit_id    INTEGER NOT NULL,
                title      TEXT NOT NULL DEFAULT '',
                started_by TEXT NOT NULL DEFAULT '',
                started_at TEXT NOT NULL,
                closed_by  TEXT NOT NULL DEFAULT '',
                closed_at  TEXT NOT NULL DEFAULT ''
            )
        ''')
        cur.execute('CREATE INDEX IF NOT EXISTS accountability_checks_root ON accountability_checks(root_id)')
        cur.execute('CREATE UNIQUE INDEX IF NOT EXISTS accountability_checks_one_open '
                    "ON accountability_checks (unit_id) WHERE closed_at = ''")
        cur.execute('''
            CREATE TABLE IF NOT EXISTS accountability_entries (
                check_id  INTEGER NOT NULL REFERENCES accountability_checks(id) ON DELETE CASCADE,
                person_id INTEGER NOT NULL,
                root_id   INTEGER NOT NULL,
                unit_id   INTEGER NOT NULL,
                rank      TEXT NOT NULL DEFAULT '',
                last      TEXT NOT NULL DEFAULT '',
                first     TEXT NOT NULL DEFAULT '',
                status    TEXT NOT NULL DEFAULT 'present',
                from_date TEXT NOT NULL DEFAULT '',
                to_date   TEXT NOT NULL DEFAULT '',
                detail    TEXT NOT NULL DEFAULT '',
                result    TEXT NOT NULL DEFAULT 'pending'
                          CHECK (result IN ('pending', 'accounted', 'help', 'unreached')),
                method    TEXT NOT NULL DEFAULT '',
                note      TEXT NOT NULL DEFAULT '',
                marked_by TEXT NOT NULL DEFAULT '',
                marked_at TEXT NOT NULL DEFAULT '',
                PRIMARY KEY (check_id, person_id)
            )
        ''')
        cur.execute('CREATE INDEX IF NOT EXISTS accountability_entries_root ON accountability_entries(root_id)')

        cur.execute('''
            CREATE TABLE IF NOT EXISTS units (
                id         INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                parent_id  INTEGER REFERENCES units(id),
                root_id    INTEGER NOT NULL,
                kind       TEXT NOT NULL,
                name       TEXT NOT NULL,
                slug       TEXT NOT NULL,
                created_at TEXT DEFAULT (to_char(now(), 'YYYY-MM-DD HH24:MI:SS')),
                UNIQUE (root_id, slug)
            )
        ''')
        cur.execute('CREATE INDEX IF NOT EXISTS units_parent ON units(parent_id)')

        # ── A1 tenancy columns. Additive and nullable here so an A0 database
        #    boots; scripts/platoons-to-units.py then backfills them, tightens
        #    them to NOT NULL and drops the old fixed-platoon columns. A fresh
        #    database already has the strict shape from the CREATE TABLEs
        #    above, so every ALTER below is a no-op on it. ──
        for table in ('personnel', 'scheduled_events', 'duty_roster', 'report_history', 'audit_log'):
            tcols = _columns(cur, table)
            if 'unit_id' not in tcols:
                cur.execute(f'ALTER TABLE {table} ADD COLUMN unit_id INTEGER')
            if 'root_id' not in tcols:
                cur.execute(f'ALTER TABLE {table} ADD COLUMN root_id INTEGER')
            cur.execute(f'CREATE INDEX IF NOT EXISTS {table}_root ON {table}(root_id)')
            cur.execute(f'CREATE INDEX IF NOT EXISTS {table}_unit ON {table}(unit_id)')
        if 'root_id' not in _columns(cur, 'personnel_profile'):
            cur.execute('ALTER TABLE personnel_profile ADD COLUMN root_id INTEGER')
        for table in ('users', 'invites'):
            tcols = _columns(cur, table)
            if 'unit_id' not in tcols:
                cur.execute(f'ALTER TABLE {table} ADD COLUMN unit_id INTEGER')
            if 'role' not in tcols:
                cur.execute(f"ALTER TABLE {table} ADD COLUMN role TEXT DEFAULT 'leader'")
            if 'root_id' not in tcols:
                cur.execute(f'ALTER TABLE {table} ADD COLUMN root_id INTEGER')
        st = _columns(cur, 'settings')
        if 'root_id' not in st:
            cur.execute('ALTER TABLE settings ADD COLUMN root_id INTEGER')
        if 'unit_id' not in st:
            cur.execute('ALTER TABLE settings ADD COLUMN unit_id INTEGER')
        # A0's settings were keyed on `key` alone; per-root settings need the
        # scope in the key. The unique index below is the new key.
        cur.execute('ALTER TABLE settings DROP CONSTRAINT IF EXISTS settings_pkey')
        cur.execute('CREATE UNIQUE INDEX IF NOT EXISTS settings_scope_key '
                    'ON settings (root_id, COALESCE(unit_id, 0), key)')

        # ── Migrations ──
        cols = _columns(cur, 'personnel')
        if 'present_date' not in cols:
            cur.execute("ALTER TABLE personnel ADD COLUMN present_date TEXT DEFAULT ''")
        # Accounted for by hand every day, but never stands in formation:
        # formation mode skips them and the Strength report counts them apart.
        if 'no_formation' not in cols:
            cur.execute('ALTER TABLE personnel ADD COLUMN no_formation BOOLEAN NOT NULL DEFAULT false')

        ucols = _columns(cur, 'users')
        if 'is_active' not in ucols:
            cur.execute('ALTER TABLE users ADD COLUMN is_active BOOLEAN NOT NULL DEFAULT true')
        if 'pin_hash' not in ucols:
            cur.execute("ALTER TABLE users ADD COLUMN pin_hash TEXT DEFAULT ''")
        for col in ('clerk_user_id', 'email', 'full_name'):
            if col not in ucols:
                cur.execute(f"ALTER TABLE users ADD COLUMN {col} TEXT DEFAULT ''")

        # Only enforce uniqueness for actual Clerk IDs; legacy rows may still have empty values.
        cur.execute('DROP INDEX IF EXISTS idx_users_clerk_user_id')
        cur.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_users_clerk_user_id "
            "ON users(clerk_user_id) WHERE clerk_user_id IS NOT NULL AND clerk_user_id != ''"
        )

        pcols = _columns(cur, 'personnel_profile')
        # 'address' stays: it holds whatever prose was typed before the address
        # became five fields, and the soldier page shows it back to be
        # re-entered rather than dropping it.
        for col in ('flags', 'medical_date', 'dental_date', 'weapons_qual', 'dob',
                    'address_street', 'address_street2', 'address_city',
                    'address_state', 'address_zip'):
            if pcols and col not in pcols:
                cur.execute(f"ALTER TABLE personnel_profile ADD COLUMN {col} TEXT DEFAULT ''")

        scols = _columns(cur, 'scheduled_events')
        if 'location' not in scols:
            cur.execute("ALTER TABLE scheduled_events ADD COLUMN location TEXT DEFAULT ''")
        # A repeating absence is expanded into ordinary rows at booking time;
        # series_id only ties them together so the rest can be cancelled at once.
        if scols and 'series_id' not in scols:
            cur.execute('ALTER TABLE scheduled_events ADD COLUMN series_id TEXT')
        cur.execute('CREATE INDEX IF NOT EXISTS scheduled_events_series ON scheduled_events (series_id) '
                    'WHERE series_id IS NOT NULL')
        if scols and 'state' not in scols:
            cur.execute("ALTER TABLE scheduled_events ADD COLUMN state TEXT DEFAULT 'scheduled'")
            # Old-model rows whose whole window already passed were never activated
            # (activation was broken in production); file them as history.
            # The cutoff comes from Python, not from date('now','localtime') —
            # that is SQLite syntax Postgres has no function for, and the
            # database's own clock is the wrong clock anyway (the db container
            # is UTC). init_db() runs outside any request, so this is
            # PLATOON_TZ rather than a tenant's stored zone; for a one-shot
            # backfill of windows that already ended, a few hours either side
            # of midnight is immaterial, and it beats UTC.
            cur.execute(
                "UPDATE scheduled_events SET state = 'completed' "
                "WHERE to_date != '' AND to_date < %s", (app_today(),)
            )
        # One person, status and window is one LIVE absence (the double-tap
        # guard on POST .../schedule). A completed row is history and never
        # blocks a new booking: late, marked present, then late again the same
        # day is a second absence. Live rows from before the guard can repeat,
        # so file them down to one first: the row carrying the roster
        # (active), else the oldest. Only a double-tapped Save ever made
        # these, so the copies are the same absence and nothing is lost.
        # The first version of this index covered completed rows too; it is
        # replaced here.
        cur.execute('DROP INDEX IF EXISTS scheduled_events_dedupe')
        if not cur.execute("SELECT 1 FROM pg_indexes WHERE indexname = 'scheduled_events_live_dedupe' "
                           'AND schemaname = current_schema()').fetchone():
            cur.execute(
                'DELETE FROM scheduled_events WHERE id IN ('
                ' SELECT id FROM (SELECT id, ROW_NUMBER() OVER ('
                '  PARTITION BY person_id, status, from_date, to_date'
                "  ORDER BY (state = 'active') DESC, id) AS n"
                " FROM scheduled_events WHERE state != 'completed') ranked WHERE n > 1)")
            cur.execute('CREATE UNIQUE INDEX scheduled_events_live_dedupe '
                        'ON scheduled_events (person_id, status, from_date, to_date) '
                        "WHERE state != 'completed'")
        # Duty entries predate person_id and stored only a name snapshot.
        # Deliberately not a foreign key: deleting a soldier must not erase
        # history. The one-off backfill that linked the old snapshots to
        # soldiers matched on the fixed platoon, so it went with `platoon`;
        # production ran it long before the cutover.
        if 'person_id' not in _columns(cur, 'duty_roster'):
            cur.execute('ALTER TABLE duty_roster ADD COLUMN person_id INTEGER')

        # ── Seed legacy admin user only when Clerk is not configured ──
        cur.execute('SELECT COUNT(*) AS n FROM users')
        if cur.fetchone()['n'] == 0 and not CLERK_ENABLED:
            password = ''.join(secrets.choice(string.ascii_letters + string.digits) for _ in range(12))
            # Attached to no unit: signing in, they are offered "create a
            # unit", and creating a root makes them its owner.
            cur.execute(
                'INSERT INTO users (username, password_hash) VALUES (%s, %s) '
                'ON CONFLICT (username) DO NOTHING',
                ('admin', generate_password_hash(password))
            )
            import sys
            sys.stderr.write(f'\n{"=" * 52}\n')
            sys.stderr.write(f'  First-run admin account created\n')
            sys.stderr.write(f'  Username : admin\n')
            sys.stderr.write(f'  Password : {password}\n')
            sys.stderr.write(f'  Change this password after first login!\n')
            sys.stderr.write(f'{"=" * 52}\n\n')
            sys.stderr.flush()

        # ── RLS policies and the pre-tenant front door: every boot, idempotent ──
        for name in ('rls.sql', 'auth_functions.sql', 'admin_functions.sql', 'billing_functions.sql'):
            with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'sql', name), encoding='utf-8') as fh:
                cur.execute(fh.read())

        conn.commit()
    finally:
        # A failed body leaves the transaction aborted, so this unlock can
        # raise — and an exception here would replace the real one. Closing
        # the connection releases a session-level advisory lock anyway, so
        # the explicit unlock is a courtesy, not a requirement.
        try:
            cur.execute('SELECT pg_advisory_unlock(%s)', (INIT_DB_LOCK_KEY,))
        except Exception:
            pass
        conn.close()


init_db()


def _assert_rls_safe_role():
    """Table owners and BYPASSRLS roles skip policies silently, and that looks
    exactly like working. Refuse to run as one. init_db() connects as the
    owner on purpose; everything else in this process uses DATABASE_URL.

    Three ways in, not one: the explicit BYPASSRLS attribute, SUPERUSER (which
    bypasses policies without ever setting rolbypassrls), and owning the table —
    including owning it through a granted role, which is why ownership is tested
    with pg_has_role rather than by comparing names.
    """
    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
        me = conn.execute('SELECT current_user AS u, rolsuper, rolbypassrls '
                          'FROM pg_roles WHERE rolname = current_user').fetchone()
        owned = conn.execute(
            'SELECT tablename FROM pg_tables WHERE schemaname = current_schema() '
            "AND pg_has_role(current_user, tableowner, 'USAGE')"
        ).fetchall()
    if me['rolsuper'] or me['rolbypassrls'] or owned:
        raise SystemExit(
            f"refusing to start: DATABASE_URL connects as {me['u']}, which could bypass row-level security "
            f"(superuser={me['rolsuper']}, bypassrls={me['rolbypassrls']}, owns {len(owned)} tables). "
            'Use the platoon_app role.')


_assert_rls_safe_role()


# ── Audit log helper ──

def log_action(action, details='', unit_id=None):
    """Write one audit row onto the caller's transaction.

    It commits with the change it describes, so an audit row can never survive
    a change that failed. The converse is the trap: under SQLite this had its
    own connection, so a failed audit insert hurt nobody. On the shared
    request connection a failed statement ABORTS the whole transaction —
    including the change being audited — and Postgres then turns the COMMIT in
    _close_db() into a silent ROLLBACK. Swallowing that exception used to mean
    the user marked a soldier present, got a 200, and lost the change with
    nothing written anywhere. It still must not raise (an audit failure is not
    worth breaking a request over), but it is never invisible again, and
    _close_db() no longer reports success on an aborted transaction.
    """
    try:
        conn = get_db()
        user_id, username = 0, 'system'
        try:
            user = getattr(g, 'current_user', None)
            if user:
                user_id, username = user['id'], user['username']
        except Exception:
            pass
        # root_id comes from the transaction's own tenant GUC rather than from
        # the caller: an audit row belongs to whoever's transaction wrote it,
        # and taking it from anywhere else would be a row the RLS policy on
        # audit_log rejects (WITH CHECK) — i.e. a silently aborted request.
        root_id = conn.execute(
            "SELECT NULLIF(current_setting('app.root_id', true), '')::int AS root_id"
        ).fetchone()['root_id']
        if root_id is None:
            # Pre-tenant actions (a stranger's first sign-in) are not audited;
            # UNIT_CREATE is the first row of a new tenant.
            return
        conn.execute(
            'INSERT INTO audit_log (user_id, username, action, details, unit_id, timestamp, root_id) '
            'VALUES (%s, %s, %s, %s, %s, %s, %s)',
            (user_id, username, action, str(details),
             unit_id if isinstance(unit_id, int) else None, app_stamp(), root_id)
        )
    except Exception:
        app.logger.exception(
            'audit log write failed for action %r (unit %r) — the request '
            'transaction is now aborted and its change will NOT be committed',
            action, unit_id)


# ── Auth helpers ──

def _get_request_origin():
    forwarded_proto = request.headers.get('X-Forwarded-Proto', '').split(',')[0].strip()
    forwarded_host = request.headers.get('X-Forwarded-Host', '').split(',')[0].strip()
    proto = forwarded_proto or request.scheme
    host = forwarded_host or request.host
    return f'{proto}://{host}'


def _get_session_token():
    auth_header = request.headers.get('Authorization', '')
    if auth_header.lower().startswith('bearer '):
        return auth_header.split(' ', 1)[1].strip()
    return request.cookies.get('__session', '').strip()


def _signing_key_for(token):
    """Resolve the token's signing key, tolerating a brief Clerk outage.

    A DNS or network blip while refetching the key set must not look like an
    invalid token, so fall back to the last key set we fetched successfully.
    Matching is still by exact `kid`, so this can never validate a token with
    the wrong key -- it only survives the window where Clerk is unreachable.
    """
    global _JWKS_LAST_GOOD
    try:
        key = _JWKS_CLIENT.get_signing_key_from_jwt(token)
        _JWKS_LAST_GOOD = _JWKS_CLIENT.get_jwk_set()  # already cached; no extra fetch
        return key
    except PyJWKClientConnectionError:
        if _JWKS_LAST_GOOD is None:
            raise
        kid = jwt.get_unverified_header(token).get('kid')
        for key in _JWKS_LAST_GOOD.keys:
            if key.key_id == kid:
                app.logger.warning('Clerk JWKS unreachable; using the last known-good key set.')
                return key
        raise


def _verify_clerk_session_token():
    if not CLERK_ENABLED:
        return None, 'Clerk is not configured on the server.'

    token = _get_session_token()
    if not token:
        return None, 'Unauthorized'

    try:
        signing_key = _signing_key_for(token)
        claims = jwt.decode(
            token,
            signing_key.key,
            algorithms=['RS256'],
            options={'require': ['exp', 'iat', 'nbf', 'sub']},
        )
    except (PyJWKClientConnectionError, URLError) as exc:
        # Clerk itself is unreachable. This is our problem, not a bad session:
        # report it as 503 so the client retries instead of signing the user out.
        app.logger.warning('Clerk JWKS fetch failed: %s', exc)
        return None, CLERK_UNREACHABLE
    except (jwt.PyJWTError, ValueError) as exc:
        # PyJWTError covers InvalidTokenError plus PyJWKClientError, which is
        # raised when the token's signing key isn't in our instance's JWKS
        # (e.g. a token minted by a different Clerk instance). Treat all of
        # these as an auth failure (401) rather than letting them 500.
        return None, str(exc) or 'Unauthorized'

    permitted_origins = CLERK_AUTHORIZED_PARTIES or [_get_request_origin()]
    azp = claims.get('azp')
    if azp and azp not in permitted_origins:
        return None, 'Unauthorized'

    if claims.get('sts') == 'pending':
        return None, 'Account setup is still pending in Clerk.'

    return claims, None


def _auth_status_for(error):
    if error.startswith('Clerk is not configured'):
        return 500
    # 503, not 401: the session may be perfectly valid, we just could not check
    # it. A 401 makes the client sign the user out over a transient blip.
    return 503 if error == CLERK_UNREACHABLE else 401


def clerk_auth_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        claims, error = _verify_clerk_session_token()
        if error:
            return jsonify({'error': error}), _auth_status_for(error)
        g.auth_claims = claims
        return f(*args, **kwargs)
    return decorated


def get_current_user():
    if hasattr(g, 'current_user'):
        return g.current_user

    claims = getattr(g, 'auth_claims', None)
    if not claims:
        claims, error = _verify_clerk_session_token()
        if error:
            g.auth_error = error
            return None
        g.auth_claims = claims

    clerk_user_id = claims.get('sub')
    if not clerk_user_id:
        return None
    conn = get_db()
    user = conn.execute('SELECT * FROM auth_user_by_clerk_id(%s)', (clerk_user_id,)).fetchone()
    g.current_user = dict(user) if user else None
    return g.current_user


# ── Invitations ──
# Sign-up is open: anyone with a Clerk account gets a row here, attached to
# nothing, and either creates their own tree or presents an invite. An invite
# is what attaches an account to somebody else's tree, at one unit and in one
# role.
INVITE_EXPIRY_DAYS = 7
ACCOUNT_INACTIVE = 'Your account has been deactivated. Ask an organization owner to reactivate it.'


def _inactive_response():
    return jsonify({'error': ACCOUNT_INACTIVE, 'code': 'account_inactive', 'is_active': False}), 403


def _lock_user_management(conn):
    # Account changes are rare. One transaction lock also covers cross-root
    # platform moves and restore, avoiding last-owner races and lock ordering
    # cycles across organizations. SQL admin_move_user uses the same key.
    conn.execute('SELECT pg_advisory_xact_lock(418761, 0)')


def _active_owner_count(conn):
    return conn.execute(
        "SELECT count(*) AS n FROM users WHERE role = 'owner' AND unit_id = %s "
        "AND clerk_user_id != '' AND is_active", (_root(),)).fetchone()['n']


def _display_name_for_user(payload):
    for key in ('full_name', 'username', 'email'):
        value = (payload.get(key) or '').strip()
        if value:
            return value
    return 'User'


def _claim_invite(conn, token, clerk_user_id):
    """Accept the live invite behind `token` for this Clerk account, or None.

    Accepting is one conditional UPDATE, so of two sign-ins racing the same
    single-use link exactly one gets it; the other lands as if it had none.
    Leaves the invite's tenant declared, so the expiry it is judged against
    and the accepted_at it is stamped with are read on the clock that minted
    it. The caller's rollback on a later failure un-accepts it.
    """
    if not token:
        return None
    # Pre-tenant, so this is FALLBACK_TZ: it is only the coarse filter that
    # fetches the invite row. The expiry that counts is re-checked below on the
    # invite's OWN tenant clock, which is the clock create_invite wrote it on.
    # ponytail: when FALLBACK_TZ runs ahead of the tenant's zone this filter is
    # the stricter of the two and can drop an invite a few hours early. That
    # fails safe (it never admits an expired one) and the alternative is
    # changing auth_invite().
    invite = conn.execute('SELECT * FROM auth_invite(%s, %s)', (token, app_stamp())).fetchone()
    if not invite:
        return None
    set_tenant(conn, invite['root_id'])
    g.tz = _tenant_timezone(conn, invite['root_id']) if invite['root_id'] else FALLBACK_TZ
    now = app_stamp()
    if invite['expires_at'] <= now:
        return None
    claimed = conn.execute(
        "UPDATE invites SET accepted_at = %s, accepted_by = %s WHERE token = %s AND accepted_at = '' "
        'RETURNING token', (now, clerk_user_id, token)).fetchone()
    return invite if claimed else None


def _note_invite_failure(conn, token):
    """Record on g why a presented invite was not redeemed, for
    /api/auth/sync to report as invite_status: 'expired', 'used' or 'invalid'.
    Without it a dead link silently became "create your own organization".
    Read after _claim_invite(), so a tenant it declared puts the expiry on
    the invite's own clock; a live answer means a lost race, i.e. used."""
    status = conn.execute('SELECT auth_invite_status(%s, %s) AS s', (token, app_stamp())).fetchone()['s']
    g.invite_status = 'used' if status == 'live' else status


def sync_clerk_user(payload):
    claims = getattr(g, 'auth_claims', None)
    if not claims:
        claims, error = _verify_clerk_session_token()
        if error:
            return None, error
        g.auth_claims = claims

    clerk_user_id = claims.get('sub')
    if not clerk_user_id:
        return None, 'Missing Clerk user id.'

    username = (payload.get('username') or '').strip()
    email = (payload.get('email') or '').strip().lower()
    full_name = (payload.get('full_name') or '').strip()
    if not username:
        username = email or f'user-{clerk_user_id[:8]}'

    conn = get_db()
    _lock_user_management(conn)
    token = payload['invite_token'].strip() if isinstance(payload.get('invite_token'), str) else ''
    g.pop('invite_status', None)
    try:
        existing = conn.execute('SELECT * FROM auth_user_by_clerk_id(%s)', (clerk_user_id,)).fetchone()
        if existing:
            if not existing['is_active']:
                return None, ACCOUNT_INACTIVE
            # Signed up, found nothing to join, then followed an invite link:
            # the account exists but is attached nowhere, so the invite is
            # still what attaches it. An attached account is never moved by one.
            if existing['unit_id'] is None and token:
                if _claim_invite(conn, token, clerk_user_id):
                    conn.execute('SELECT * FROM auth_attach_invited_user(%s, %s, %s)',
                                 (existing['id'], token, clerk_user_id))
                    existing = conn.execute('SELECT * FROM auth_user_by_clerk_id(%s)', (clerk_user_id,)).fetchone()
                else:
                    _note_invite_failure(conn, token)
            set_tenant(conn, existing.get('root_id'))
            g.tz = _tenant_timezone(conn, existing['root_id']) if existing.get('root_id') else FALLBACK_TZ
            # username is set once, when the account is made: after that it is
            # an owner's to rename (update_user), and a report's created_by is
            # matched against it, so a sign-in must not put the Clerk handle back.
            if existing['root_id'] is not None:
                conn.execute('UPDATE users SET email = %s, full_name = %s WHERE id = %s',
                             (email, full_name, existing['id']))
            row = conn.execute('SELECT * FROM auth_user_by_clerk_id(%s)', (clerk_user_id,)).fetchone()
            g.current_user = dict(row)
            return g.current_user, None

        invite = _claim_invite(conn, token, clerk_user_id)
        if token and not invite:
            _note_invite_failure(conn, token)
        legacy = conn.execute('SELECT * FROM auth_user_by_identity(%s, %s)', (email, username)).fetchone()
        # The email and username arrive in the request body, so a matching row
        # is not proof of who is signing in — the invite is. An attached row may
        # only be claimed when a live invite for that same tenant vouches for
        # it; otherwise this is an ordinary stranger sign-in and the row is not
        # even acknowledged.
        if legacy and legacy['root_id'] is not None and not (
                invite and invite['root_id'] == legacy['root_id']):
            legacy = None

        if legacy:
            if not legacy['is_active']:
                return None, ACCOUNT_INACTIVE
            unit_id, role, root_id = legacy['unit_id'], legacy['role'], legacy['root_id']
            if invite:
                unit_id, role, root_id = invite['unit_id'], invite['role'], invite['root_id']
            conn.execute('SELECT * FROM auth_claim_legacy_user(%s, %s, %s, %s, %s, %s, %s, %s)',
                         (legacy['id'], clerk_user_id, username, email, full_name, unit_id, role, root_id))
        else:
            unit_id, role, root_id = ((invite['unit_id'], invite['role'], invite['root_id'])
                                      if invite else (None, 'leader', None))
            conn.execute('SELECT * FROM auth_create_user(%s, %s, %s, %s, %s, %s, %s)',
                         (clerk_user_id, username, email, full_name, unit_id, role, root_id))
        set_tenant(conn, root_id)
        g.tz = _tenant_timezone(conn, root_id) if root_id else FALLBACK_TZ
        row = conn.execute('SELECT * FROM auth_user_by_clerk_id(%s)', (clerk_user_id,)).fetchone()
        if not row:
            # Two Clerk accounts raced the same legacy row: the loser's claim
            # matched nothing and raised nothing, so there is no user to return.
            # Saying so beats handing the route a None it would 500 on.
            return None, 'Sign-in could not be completed; try again.'
        g.current_user = dict(row)
        return g.current_user, None
    except psycopg.errors.UniqueViolation:
        # username is UNIQUE; the caller's Clerk handle collides with someone
        # else's local username. Retry once with the email-derived fallback.
        conn.rollback()
        fallback = email or f'user-{clerk_user_id[:8]}'
        if payload.get('username') != fallback:
            return sync_clerk_user(dict(payload, username=fallback))
        return None, 'That username is already in use locally. Ask an owner to rename or merge the account.'


def _unauthenticated_response():
    error = getattr(g, 'auth_error', '') or 'Unauthorized'
    if error == ACCOUNT_INACTIVE:
        return _inactive_response()
    return jsonify({'error': error}), _auth_status_for(error)


def _billing_row(conn, user):
    """This attached account's subscriptions row, created on first sight.

    The trial starts here — at the first sign-in that finds the account
    effectively billed — not at account creation, so an account that existed
    before billing, or while BILLING_DEFAULT was off, gets its full trial from
    the day billing first applies to it. Two workers can race the INSERT;
    ON CONFLICT DO NOTHING makes the loser re-read the winner's row.

    The request's transaction commits only on a success response, so a first
    request that 4xxs rolls the new row back; the trial is keyed to the first
    successful request.
    """
    row = conn.execute('SELECT * FROM subscriptions WHERE user_id = %s', (user['id'],)).fetchone()
    if row is None:
        conn.execute('INSERT INTO subscriptions (user_id, root_id) VALUES (%s, %s) ON CONFLICT (user_id) DO NOTHING',
                     (user['id'], user['root_id']))
        row = conn.execute('SELECT * FROM subscriptions WHERE user_id = %s', (user['id'],)).fetchone()
    row = _inherit_trial(conn, user, dict(row))
    if row['trial_started_at'] is None and _billing_verdict(row, user)['state'] != 'COMPED':
        now = billing_rules.utcnow()
        started = conn.execute(
            'UPDATE subscriptions SET trial_started_at = %s, trial_ends_at = %s, updated_at = now() '
            'WHERE user_id = %s AND trial_started_at IS NULL RETURNING *',
            (now, now + billing_rules.TRIAL_DAYS * billing_rules.DAY, user['id'])).fetchone()
        if started:
            row = dict(started)
            _record_trial(conn, user, row)
    return row


def _own_clerk_id(user):
    """The trial ledger's key: the signed-in caller's own Clerk id, as
    _resolved_user() / sync_clerk_user() found it from the verified session.
    Never a value from a request body or a backup file."""
    return user.get('clerk_user_id') or ''


def _record_trial(conn, user, row):
    """Put this account's trial stamps on its login's ledger entry (a merge:
    see billing_trial_record)."""
    if _own_clerk_id(user) and row.get('trial_started_at') is not None:
        conn.execute('SELECT billing_trial_record(%s, %s, %s, %s)',
                     (_own_clerk_id(user), row['trial_started_at'], row['trial_ends_at'], row['extended_at']))


def _inherit_trial(conn, user, row):
    """The trial follows the login, not the users row. A row made after the
    old one was deleted (a re-invite, a restore, another organization) takes
    the earlier trial its Clerk identity already had -- so it lands in GRACE or
    LOCKED, extension spent, instead of a fresh 14 days. Only the three stamps
    move; billing_mode and the Stripe columns are this row's own. A row whose
    stamps the ledger does not know yet (one restored for an identity never
    seen, or one that predates the ledger) is recorded onto it.

    One indexed read per request; a write only when the two disagree."""
    clerk_id = _own_clerk_id(user)
    if not clerk_id:
        return row
    ledger = conn.execute('SELECT * FROM billing_trial_get(%s)', (clerk_id,)).fetchone()
    stamps = billing_rules.inherit_trial(row, dict(ledger) if ledger else None)
    if any(stamps[k] != row.get(k) for k in billing_rules.TRIAL_STAMPS):
        row = dict(conn.execute(
            'UPDATE subscriptions SET trial_started_at = %s, trial_ends_at = %s, extended_at = %s, '
            'updated_at = now() WHERE user_id = %s RETURNING *',
            (stamps['trial_started_at'], stamps['trial_ends_at'], stamps['extended_at'], user['id'])).fetchone())
    if stamps['trial_started_at'] is not None and (
            ledger is None or any(stamps[k] != ledger[k] for k in billing_rules.TRIAL_STAMPS)):
        _record_trial(conn, user, row)
    return row


def _billing_verdict(row, user):
    return billing_rules.billing_state(
        row, billing_rules.utcnow(), default_on=BILLING_DEFAULT_ON,
        platform_admin=_platform_admin_flag(user) is True, enabled=STRIPE_ENABLED)


def _load_billing(user):
    """Compute this request's billing verdict onto g. None for the unattached:
    they have no tenant, no row, and the create-unit screen is never gated."""
    g.billing_row = None
    g.billing = None
    if user.get('unit_id') is None:
        return
    g.billing_row = _billing_row(get_db(), user)
    g.billing = _billing_verdict(g.billing_row, user)


def _billing_block():
    """The 402, or None. Called by the three tenant decorators after
    _resolved_user(); platform_admin_required never comes through here
    (it declares no tenant and /api/admin/ is exempt anyway).

    It runs ahead of each decorator's own 403, so a locked account gets the
    same answer on every route whatever its role: the lock is a fact about the
    account, not about who may use that route. Without that, a locked leader
    hitting an owner route would be told 'Forbidden' and go looking for a
    permission problem that isn't there."""
    b = g.get('billing')
    if not b or b['state'] != 'LOCKED':
        return None
    if request.path == '/api/me' or request.path.startswith(BILLING_EXEMPT_PREFIXES):
        return None
    return jsonify({'error': 'subscription_required', 'billing': _billing_payload()}), 402


def _stripe_customer_for_mode(row):
    """The bare Stripe customer id when the stored one belongs to the active
    mode; None otherwise (a mode switch simply makes a new customer)."""
    stored = (row or {}).get('stripe_customer_id') or ''
    prefix = f'{STRIPE_MODE}:'
    return (stored[len(prefix):] or None) if stored.startswith(prefix) else None


# ── Stripe seams ──
# One function per Stripe call the app makes. Everything above them is
# testable with these replaced; nothing else in server.py touches the SDK
# except the webhook's signature check.
def _stripe_prices():
    return stripe.Price.list(lookup_keys=list(PRICE_LOOKUP_KEYS), active=True, limit=10).data


def _stripe_customer_create(params, idempotency_key):
    return stripe.Customer.create(**params, idempotency_key=idempotency_key)


def _stripe_checkout(params):
    return stripe.checkout.Session.create(**params)


def _stripe_portal(params):
    return stripe.billing_portal.Session.create(**params)


def _stripe_cancel(subscription_id):
    stripe.Subscription.cancel(subscription_id)


def _stripe_invoices(customer_id):
    return stripe.Invoice.list(customer=customer_id, limit=BILLING_HISTORY_LIMIT).data


def _stripe_subscription_list(customer_id):
    """This customer's subscriptions, newest first, as plain dicts: a
    StripeObject is not dict-like in stripe-python >= 12 and
    _subscription_fields reads with .get(), like the webhook's json.loads."""
    return [s.to_dict() for s in stripe.Subscription.list(customer=customer_id, status='all', limit=100).data]


def _stripe_card(customer_id):
    """The card Stripe will charge next, or None. Checkout in subscription mode
    puts the card on the subscription, the portal on the customer's invoice
    settings, so the customer's cards are listed rather than one field read."""
    cards = stripe.Customer.list_payment_methods(customer_id, type='card', limit=1).data
    return cards[0].card if cards else None


PRICES_TTL = 3600
# A failure is cached too, briefly: one browser polling /api/me during a
# Stripe outage would otherwise park a sync worker per request.
PRICES_FAIL_TTL = 60
_PRICES_CACHE = (0.0, [])   # (expires_at_monotonic, prices)


def _prices_cached():
    """Both prices by lookup key, or [] — never one of them, never a stale
    amount. Per worker; a restart simply re-asks."""
    global _PRICES_CACHE
    expires, prices = _PRICES_CACHE
    if time.monotonic() < expires:
        return prices
    if not STRIPE_ENABLED:
        return []
    try:
        found = {p.lookup_key: p for p in _stripe_prices() if p.lookup_key in PRICE_LOOKUP_KEYS}
        prices = [{'id': found[k].id, 'lookup_key': k, 'amount': found[k].unit_amount,
                   'interval': found[k].recurring.interval, 'currency': found[k].currency}
                  for k in PRICE_LOOKUP_KEYS if k in found]
        if len(prices) != len(PRICE_LOOKUP_KEYS):
            app.logger.warning('Stripe returned %d of %d prices; showing none', len(prices), len(PRICE_LOOKUP_KEYS))
            prices, ttl = [], PRICES_FAIL_TTL
        else:
            ttl = PRICES_TTL
    except Exception as exc:
        app.logger.warning('could not fetch Stripe prices: %s', exc)
        prices, ttl = [], PRICES_FAIL_TTL
    _PRICES_CACHE = (time.monotonic() + ttl, prices)
    return prices


def _billing_payload():
    b = g.get('billing')
    if b is None:
        return None
    row = g.get('billing_row') or {}
    wants_prices = not b['subscribed'] and b['state'] != 'COMPED'
    return {**b,
            'prices': [{k: v for k, v in p.items() if k != 'id'} for p in _prices_cached()] if wants_prices else [],
            'portal_available': _stripe_customer_for_mode(row) is not None}


# The Billing page's card and invoice history, straight from Stripe and never
# stored: the webhook mirrors only what access depends on. Cached per customer
# per worker for the same reason the prices are — the lookup blocks a sync
# worker — and briefly, so a card changed in the portal shows up on return.
BILLING_HISTORY_LIMIT = 12
BILLING_DETAILS_TTL = 30
_BILLING_DETAILS_CACHE = {}   # (customer_id, row version) -> (expires_at_monotonic, details)
CARD_BRANDS = ('amex', 'diners', 'discover', 'eftpos_au', 'jcb', 'mastercard', 'unionpay', 'visa')
INVOICE_STATUSES = ('draft', 'open', 'paid', 'uncollectible', 'void')


def _sget(obj, name):
    """A field off a StripeObject (attribute access; not dict-like since
    stripe-python 12) or off a plain dict, the shape the tests hand in."""
    if obj is None:
        return None
    if isinstance(obj, dict):
        return obj.get(name)
    return getattr(obj, name, None)


def _stamp_iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat() if isinstance(ts, int) else None


def _stripe_token(value):
    """An id or invoice number as Stripe writes them (in_1Abc, 7F3A2B-0001), or None."""
    return value if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_-]{1,64}', value) else None


def _https_or_none(url):
    return url if isinstance(url, str) and url.startswith('https://') else None


def _card_payload(card):
    if card is None:
        return None
    brand, last4 = _sget(card, 'brand'), _sget(card, 'last4')
    month, year = _sget(card, 'exp_month'), _sget(card, 'exp_year')
    return {'brand': brand if brand in CARD_BRANDS else 'card',
            'last4': last4 if isinstance(last4, str) and re.fullmatch(r'\d{4}', last4) else None,
            'exp_month': month if isinstance(month, int) else None,
            'exp_year': year if isinstance(year, int) else None}


def _invoice_payload(inv):
    # The service period is on the line, not the invoice: an invoice's own
    # period_start/period_end describe the usage window before it, which for a
    # subscription's first invoice is a zero-length span at checkout.
    lines = _sget(_sget(inv, 'lines'), 'data') or []
    period = _sget(lines[0], 'period') if lines else None
    status = _sget(inv, 'status')
    total = _sget(inv, 'total')
    currency = _sget(inv, 'currency')
    return {'id': _stripe_token(_sget(inv, 'id')),
            'number': _stripe_token(_sget(inv, 'number')),
            'created': _stamp_iso(_sget(inv, 'created')),
            'period_start': _stamp_iso(_sget(period, 'start')),
            'period_end': _stamp_iso(_sget(period, 'end')),
            'status': status if status in INVOICE_STATUSES else None,
            'amount': total if isinstance(total, int) else None,
            'currency': currency if isinstance(currency, str) and re.fullmatch(r'[a-z]{3}', currency) else None,
            'url': _https_or_none(_sget(inv, 'hosted_invoice_url')),
            'pdf': _https_or_none(_sget(inv, 'invoice_pdf'))}


def _billing_details_cached(customer_id, version):
    """{'card', 'invoices', 'stripe_error'} for one customer. A failure is an
    answer too (stripe_error: True, nothing else), cached for the same short
    while, so the page says Stripe could not be reached instead of spinning or
    500ing. `version` is the row's updated_at: any webhook write (a checkout
    landing, a cancellation) is a miss, so the page never shows the account
    as it was before the change it is returning from."""
    now = time.monotonic()
    key = (customer_id, version)
    hit = _BILLING_DETAILS_CACHE.get(key)
    if hit and now < hit[0]:
        return hit[1]
    try:
        details = {'card': _card_payload(_stripe_card(customer_id)),
                   'invoices': [_invoice_payload(i) for i in _stripe_invoices(customer_id)
                                if _sget(i, 'status') != 'draft'],
                   'stripe_error': False}
    except Exception as exc:
        app.logger.warning('could not fetch billing details from Stripe: %s', exc)
        details = {'card': None, 'invoices': [], 'stripe_error': True}
    for stale in [k for k, (exp, _) in _BILLING_DETAILS_CACHE.items() if exp <= now]:
        del _BILLING_DETAILS_CACHE[stale]
    _BILLING_DETAILS_CACHE[key] = (now + BILLING_DETAILS_TTL, details)
    return details


def _resolved_user():
    user = get_current_user()
    if not user:
        return None
    # Acquire lifecycle locks before billing can lock a subscription row;
    # deletion takes the same locks in that order before cancelling billing.
    management = ((request.path.startswith('/api/users/') and request.method in ('PUT', 'DELETE'))
                  or request.path == '/api/backup/restore')
    if management:
        _lock_user_management(get_db())
        # A concurrent demotion/deactivation may have completed while waiting.
        fresh = get_db().execute('SELECT * FROM auth_user_by_clerk_id(%s)',
                                 (user.get('clerk_user_id', ''),)).fetchone()
        if not fresh:
            return None
        user = dict(fresh)
    billing_access = request.path in ('/api/me', '/api/billing/portal', '/api/billing/details', '/api/billing/refresh')
    if not user.get('is_active', True) and not billing_access:
        g.auth_error = ACCOUNT_INACTIVE
        return None
    g.current_user = user
    # Declare the tenant on this request's transaction before any other
    # statement. An unattached user has no root_id and so declares no tenant
    # at all: RLS default-deny is exactly the right answer for them.
    set_tenant(get_db(), user.get('root_id'))
    # The duty day is the tenant's, so it is read once here and cached on g for
    # the rest of the request; app_timezone() has nothing else to ask.
    g.tz = _tenant_timezone(get_db(), user['root_id']) if user.get('root_id') else FALLBACK_TZ
    _load_billing(user)
    return user


def login_required(f):
    """Signed in. Unattached users pass — only /api/me, /api/units GET/POST and
    /api/auth/sync use this alone; everything else wants attached_required."""
    @wraps(f)
    def decorated(*args, **kwargs):
        if not _resolved_user():
            return _unauthenticated_response()
        blocked = _billing_block()
        if blocked:
            return blocked
        return f(*args, **kwargs)
    return decorated


def attached_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        user = _resolved_user()
        if not user:
            return _unauthenticated_response()
        blocked = _billing_block()
        if blocked:
            return blocked
        if user.get('unit_id') is None:
            return jsonify({'error': 'Create or join a unit first.'}), 403
        return f(*args, **kwargs)
    return decorated


def owner_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        user = _resolved_user()
        if not user:
            return _unauthenticated_response()
        blocked = _billing_block()
        if blocked:
            return blocked
        if user.get('unit_id') is None or not is_owner(user):
            return jsonify({'error': 'Forbidden'}), 403
        return f(*args, **kwargs)
    return decorated


# ── The platform operator's gate ──

def _clerk_verified_email(clerk_user_id):
    """This Clerk account's primary email address — but only if Clerk itself
    says it is verified. '' when it is not, or when there is none.

    Raises on anything that is not a clean answer (no secret key, a timeout, a
    non-2xx, unparseable JSON) so the caller fails closed instead of guessing.

    api.clerk.com sits behind Cloudflare, which answers urllib's default
    User-Agent with error 1010 — hence the explicit one. The timeout matters
    more: gunicorn runs sync workers, and a hung request here parks one, so it
    is short and the caller caches the failure (see _platform_admin_verdict).
    """
    if not CLERK_SECRET_KEY:
        raise RuntimeError('CLERK_SECRET_KEY is not set; no platform admin can be verified')
    req = Request(CLERK_API_USERS + quote(str(clerk_user_id), safe=''),
                  headers={'Authorization': f'Bearer {CLERK_SECRET_KEY}',
                           'Accept': 'application/json',
                           'User-Agent': 'platoon-accountability/1.0'})
    with urlopen(req, timeout=CLERK_API_TIMEOUT) as resp:
        data = json.load(resp)
    primary = data.get('primary_email_address_id')
    for entry in data.get('email_addresses') or []:
        if entry.get('id') != primary:
            continue
        # An unverified address is one anybody can type into a sign-up form.
        if (entry.get('verification') or {}).get('status') != 'verified':
            return ''
        return (entry.get('email_address') or '').strip().lower()
    return ''


def _platform_admin_verdict(clerk_user_id):
    """True, False, or PLATFORM_ADMIN_UNKNOWN when Clerk could not be asked.

    Never raises, and never grants on failure — the caller decides what to do
    with "don't know" (403/503 on the dashboard, "no menu" on /api/me), and
    neither of them can mistake it for a yes.

    Cached per Clerk id, all three answers: the dashboard is several requests
    plus a Refresh button and none of them should cost a round trip to Clerk;
    caching only the "yes" would let any signed-in stranger make us call Clerk
    at will; and caching the failure is what stops a Clerk outage from parking
    both sync workers (see PLATFORM_ADMIN_FAIL_TTL_SECONDS). The failure's TTL
    is its own short one, so the outage is re-tested soon rather than pinned
    for five minutes.
    """
    if not clerk_user_id or not PLATFORM_ADMIN_EMAILS:
        return False
    now = time.monotonic()
    hit = _PLATFORM_ADMIN_CACHE.get(clerk_user_id)
    if hit and hit[0] > now:
        return hit[1]
    try:
        verdict = _clerk_verified_email(clerk_user_id) in PLATFORM_ADMIN_EMAILS
        ttl = PLATFORM_ADMIN_TTL_SECONDS
    except Exception as exc:
        app.logger.warning('platform admin check could not reach Clerk: %s', exc)
        verdict, ttl = PLATFORM_ADMIN_UNKNOWN, PLATFORM_ADMIN_FAIL_TTL_SECONDS
    if len(_PLATFORM_ADMIN_CACHE) > 512:
        # ponytail: one operator and a handful of curious accounts — a flush is
        # cheaper than an LRU. Revisit if this ever holds real traffic.
        _PLATFORM_ADMIN_CACHE.clear()
    _PLATFORM_ADMIN_CACHE[clerk_user_id] = (now + ttl, verdict)
    return verdict


def platform_admin_required(f):
    """The person who runs the instance, and nobody else.

    Deliberately not one of the tenant decorators: it declares NO tenant (the
    routes behind it read across all of them, through the SECURITY DEFINER
    admin_ functions) and it does not care whether the caller is attached to a
    unit. The identity comes from the verified session token's `sub` and
    nothing else — never a header, a query string or a body.

    A signed-in non-admin gets 404, not 403: there is no reason to tell them
    the surface exists. No session at all is 401, like every other API route.
    An unreachable Clerk is 503 and closed.

    Every outcome is logged against the token's `sub` — the only cross-tenant
    read in the app should leave a trace, and log_action() cannot help here
    because it needs a tenant. The sub and nothing else: an email out of the
    request would put an attacker's text in the log.
    """
    @wraps(f)
    def decorated(*args, **kwargs):
        claims, error = _verify_clerk_session_token()
        if error:
            return jsonify({'error': error}), _auth_status_for(error)
        g.auth_claims = claims
        sub = claims.get('sub')
        # The verdict first: it can block on Clerk, and holding the global
        # user-management lock across that call would stall every account
        # write in every tenant behind a stranger's (or an outage's) request.
        allowed = _platform_admin_verdict(sub)
        if allowed is True and request.path.endswith('/unit') and request.method == 'PUT':
            _lock_user_management(get_db())
        local = get_db().execute('SELECT * FROM auth_user_by_clerk_id(%s)', (sub or '',)).fetchone()
        if local and not local['is_active']:
            return _inactive_response()
        if allowed is PLATFORM_ADMIN_UNKNOWN:
            app.logger.warning('platform admin request could not be checked with Clerk: %s', sub)
            return jsonify({'error': CLERK_UNREACHABLE}), 503
        if not allowed:
            app.logger.warning('platform admin request refused for %s', sub)
            return jsonify({'error': 'Not found'}), 404
        return f(*args, **kwargs)
    return decorated


def _platform_admin_flag(u):
    """Whether to offer this user the Admin menu, for /api/me and /api/auth/sync.

    The stored email is only a hint, so it decides one thing: whether asking
    Clerk is worth it at all. Every ordinary sign-in stops on the first line
    and costs nothing; the operator's costs one lookup per TTL, and it is
    Clerk's verified answer — not the stored row — that returns True.

    `is True` rather than a truth test: an unreachable Clerk answers UNKNOWN,
    and a menu item is not worth blocking a sign-in over. The verdict is
    cached, so an outage costs one lookup per failure TTL, not one per request.
    """
    if not u.get('is_active', True) or (u.get('email') or '').strip().lower() not in PLATFORM_ADMIN_EMAILS:
        return False
    return _platform_admin_verdict(u.get('clerk_user_id') or '') is True


# ── Error handling ──
# Without this an unhandled exception is a bare 500 that nobody ever sees: the
# traceback goes nowhere useful and an /api/ caller gets an HTML error page it
# cannot parse. Log it with enough context to find the request, and keep the
# JSON contract.

@app.errorhandler(Exception)
def handle_unexpected_error(exc):
    # 404/401/405 and friends are deliberate answers, not faults — let them be.
    if isinstance(exc, HTTPException):
        return exc

    user = 'anonymous'
    current = getattr(g, 'current_user', None)
    if current:
        user = current.get('username') or f'user {current.get("id")}'
    app.logger.exception('Unhandled error: %s %s (user=%s)', request.method, request.path, user)

    if request.path.startswith('/api/'):
        return jsonify({'error': 'Something went wrong on the server.'}), 500
    return 'Something went wrong on the server.', 500


@app.after_request
def _hsts(response):
    # Only over https: the scheme is the client's, via ProxyFix behind the
    # tunnel. On plain http (the LAN address, dev) the header means nothing.
    if request.is_secure:
        response.headers.setdefault('Strict-Transport-Security', 'max-age=31536000; includeSubDomains')
    return response


@app.after_request
def _mark_db_success(response):
    # errorhandler(Exception) above turns a raised exception into a normal
    # response, so teardown_request alone cannot tell "the handler ran to
    # completion" from "the handler raised and got turned into a 500" — both
    # arrive at teardown with exc=None. after_request runs before teardown and
    # is skipped when an exception escapes with no handler, so this flag is
    # the signal teardown actually needs: set only for a response that says
    # the request succeeded.
    #
    # ...and only if the transaction can actually still commit. A statement
    # that failed earlier (log_action swallows its own on purpose) leaves the
    # connection INERROR, where Postgres answers COMMIT with ROLLBACK and
    # raises nothing. A success response there tells the user their soldier is
    # marked present when nothing was saved. This is the last point that can
    # still change the answer, so change it.
    #
    # Only a success response, deliberately. A 4xx on an aborted transaction
    # is a route that already knows: update_user() and sync_clerk_user() both
    # catch a UniqueViolation and answer 409 / "username already in use", and
    # those answers are correct and must keep their status code.
    if response.status_code < 400:
        conn = g.get('db')
        if conn is not None and conn.info.transaction_status == psycopg.pq.TransactionStatus.INERROR:
            app.logger.error(
                'Aborted transaction on %s %s: an earlier statement failed, so nothing '
                'from this request can be saved — answering 500 instead of %s',
                request.method, request.path, response.status_code)
            # after_request must hand back a real response object, not a tuple.
            body = (jsonify({'error': 'Something went wrong on the server.'})
                    if request.path.startswith('/api/')
                    else 'Something went wrong on the server.')
            return app.make_response((body, 500))
        g.db_commit = True
    return response


@app.teardown_request
def _close_db(exc):
    conn = g.pop('db', None)
    if conn is None:
        return
    try:
        # A statement that failed earlier in the request (log_action swallows
        # its own, deliberately) leaves the transaction INERROR. Postgres
        # answers COMMIT on such a transaction with ROLLBACK and raises
        # nothing, so without this check the request would report success
        # while discarding the user's change. Say so loudly instead.
        aborted = conn.info.transaction_status == psycopg.pq.TransactionStatus.INERROR
        if aborted:
            app.logger.error(
                '%s %s: transaction was aborted by an earlier failed statement; '
                'rolling back — nothing from this request was saved',
                request.method, request.path)
            conn.rollback()
        elif exc is None and g.get('db_commit'):
            conn.commit()
        else:
            conn.rollback()
    finally:
        _pool.putconn(conn)


# ── Auth routes ──

# The marketing site -- the front page, the guides, the privacy policy and the
# terms -- is its own repo now (platoon-site), a Cloudflare Worker on
# platoonmanager.com. That Worker hands every path it has no file for to this
# server, which is why an invite link or an old app bookmark on the apex still
# works. This server no longer serves any marketing page; it 301s the URLs it
# used to answer to the same page there, because Google's OAuth consent screen,
# old shared links and search results still point at them on this host.
MARKETING_URL = os.environ.get('MARKETING_URL', 'https://platoonmanager.com').rstrip('/')

# Where the marketing site's 'Sign in' sends people.
APP_URL = os.environ.get('APP_URL', 'https://app.platoonmanager.com')

# Each old public path and the canonical URL of its page on the marketing site.
# Literal routes only: a path is never built into a redirect from anything the
# request chose, except a guide's slug under /blog/, which the site itself 404s.
MARKETING_PAGES = {
    '/home': '/',
    '/welcome': '/',
    '/blog': '/blog',
    '/privacy': '/privacy',
    '/legal/privacy': '/privacy',
    '/terms': '/terms',
    '/legal/terms': '/terms',
    '/robots.txt': '/robots.txt',
    '/sitemap.xml': '/sitemap.xml',
}
_GUIDE_SLUG = re.compile(r'^[a-z0-9-]{1,100}$')


def _marketing_redirect(path):
    target = MARKETING_URL + path
    if request.query_string:
        target += '?' + request.query_string.decode('latin-1')
    return redirect(target, code=301)


# The hostname the app answered on before the product had its own domain. It is
# retired by 301, not by switching it off: people have it bookmarked.
LEGACY_HOSTS = tuple(h.strip().lower() for h in os.environ.get(
    'LEGACY_HOSTS', 'platoon.carr7.com').split(',') if h.strip())


@app.before_request
def redirect_legacy_host():
    """301 the old hostname onto the new domain.

    Every URL on the old host is an *app* URL -- a leader's bookmark is
    `/<unit>/accountability`, not a front page -- so only '/' goes to the
    marketing site and every other path keeps itself, and its query, on the app
    subdomain. Sending them all to the front page would turn every bookmark in
    the company into a brochure.

    Two deliberate exemptions. `/api/` is left alone because a cross-origin 301
    does not move anybody: it breaks an open tab's in-flight request instead,
    and at 0630 that is somebody's accountability entry. Non-GET is left alone
    because a 301 turns a POST into a GET and drops the body. Either way the
    next navigation moves them, which is what actually retires the host.
    """
    if request.method not in ('GET', 'HEAD') or request.path.startswith('/api/'):
        return None
    if (request.host or '').split(':')[0].lower() not in LEGACY_HOSTS:
        return None
    if request.path == '/':
        return redirect(MARKETING_URL, code=301)
    target = APP_URL.rstrip('/') + request.path
    if request.query_string:
        target += '?' + request.query_string.decode('latin-1')
    return redirect(target, code=301)


@app.route('/')
def index():
    return send_from_directory('.', 'index.html')


@app.route('/app')
def app_entry():
    """The marketing site's 'Sign in' is /app, and the Worker sends it to
    APP_URL. Should one reach this server anyway, the app is already at '/'."""
    return redirect('/', code=302)


@app.route('/home')
@app.route('/welcome')
@app.route('/blog')
@app.route('/privacy')
@app.route('/legal/privacy')
@app.route('/terms')
@app.route('/legal/terms')
@app.route('/robots.txt')
@app.route('/sitemap.xml')
def marketing_page():
    return _marketing_redirect(MARKETING_PAGES[request.path])


@app.route('/blog/<slug>')
def blog_post(slug):
    """A guide. Only a well-formed slug is sent on; the marketing site decides
    whether that guide exists."""
    if not _GUIDE_SLUG.match(slug):
        abort(404)
    return _marketing_redirect(f'/blog/{slug}')


# Everything the browser may fetch from the repo root. The fallback below used to
# serve any file that existed, which handed server.py to anyone who asked for it;
# only these are assets.
STATIC_DIRS = ('images/',)
STATIC_FILES = ('manifest.json', 'sw.js')


@app.route('/<path:path>')
def spa_fallback(path):
    if path.startswith('api/'):
        return jsonify({'error': 'Not found'}), 404
    # '/blog/' or '/privacy/' is not a route of its own; send it to the page on
    # the marketing site rather than serving the app shell under its name. An
    # SPA route with a slash still gets the shell.
    bare = '/' + path.rstrip('/')
    if path.endswith('/'):
        if bare in MARKETING_PAGES:
            return _marketing_redirect(MARKETING_PAGES[bare])
        if bare.startswith('/blog/') and _GUIDE_SLUG.match(bare[len('/blog/'):]):
            return _marketing_redirect(bare)
    root = app.static_folder or '.'
    is_asset = path in STATIC_FILES or path.startswith(STATIC_DIRS)
    if is_asset and os.path.isfile(os.path.join(root, path)):
        return send_from_directory(root, path)
    return send_from_directory('.', 'index.html')


@app.route('/api/auth/config', methods=['GET'])
def auth_config():
    return jsonify({
        'enabled': CLERK_ENABLED,
        'publishable_key': CLERK_PUBLISHABLE_KEY,
        'frontend_api_url': CLERK_FRONTEND_API_URL,
        'app_env': APP_ENV,
    })


def _user_json(conn, u):
    unit = _unit_row(conn, u['unit_id']) if u.get('unit_id') else None
    return {'id': u['id'], 'username': u['username'], 'email': u.get('email', ''),
            'full_name': u.get('full_name', ''), 'unit_id': u.get('unit_id'),
            'unit_name': unit['name'] if unit else '', 'unit_slug': unit['slug'] if unit else '',
            'role': u.get('role'), 'root_id': u.get('root_id'),
            'is_active': u.get('is_active', True),
            'timezone': app_timezone(),
            'needs_unit': u.get('unit_id') is None}


def _invited_by(conn, u):
    """The display name of whoever's invite this user walked in on, or ''.

    Deliberately NOT part of _user_json(): that also builds every row of
    /api/users, and one invite query per person there is an N+1. Only the two
    routes that answer "who am I" pay for it, and only after they have declared
    a tenant — `invites` and `users` are both under RLS, so this can never see
    past the caller's own organization.
    """
    if not u.get('root_id') or not u.get('clerk_user_id'):
        return ''
    row = conn.execute(
        # Only a real account is named: an invite minted by a script (the
        # Clerk cutover's 'clerk-prod-cutover') has no user row, and showing
        # that label told an owner they were invited by a machine.
        'SELECT COALESCE(NULLIF(usr.full_name, %s), usr.username) AS name '
        'FROM invites i JOIN users usr ON usr.username = i.created_by '
        'WHERE i.accepted_by = %s ORDER BY i.accepted_at DESC LIMIT 1',
        ('', u['clerk_user_id'])).fetchone()
    return (row['name'] or '') if row else ''


@app.route('/api/auth/sync', methods=['POST'])
@clerk_auth_required
def auth_sync():
    payload = request.get_json() or {}
    user, error = sync_clerk_user(payload)
    if error:
        if error == ACCOUNT_INACTIVE:
            return _inactive_response()
        return jsonify({'error': error}), 409
    # This route is @clerk_auth_required alone, so nothing has declared a
    # tenant for it. log_action() takes root_id from the GUC and writes
    # nothing when there is none — without this the LOGIN row was silently
    # dropped for everyone. A stranger's first sign-in still isn't audited:
    # they belong to no tenant yet, and UNIT_CREATE is their first row.
    set_tenant(get_db(), user['root_id'])
    g.tz = _tenant_timezone(get_db(), user['root_id']) if user['root_id'] else FALLBACK_TZ
    _load_billing(user)
    log_action('LOGIN', f'Clerk user signed in: {_display_name_for_user(user)}')
    extra = {'invite_status': g.invite_status} if g.get('invite_status') else {}
    return jsonify({**_user_json(get_db(), user), 'invited_by': _invited_by(get_db(), user),
                    'platform_admin': _platform_admin_flag(user),
                    'quick_add': _quick_add_on(user),
                    'billing': _billing_payload(), **extra})


# ── iOS app sign-in handoff ──
# The iOS app (mobile/) is a WKWebView on this same site, and Google refuses
# to sign anybody in inside an embedded web view. So the app opens
# /?native-signin=<nonce> in an in-app Safari sheet, the user signs in there
# however they like, and the page asks this route for a Clerk sign-in token
# for the account it is now signed in as. The page hands the token to the app
# through its URL scheme and the app redeems it with Clerk's `ticket`
# strategy. The token is single-use and lives NATIVE_TICKET_TTL_SECONDS; it is
# never stored here, never logged, and only ever minted for the caller's own
# Clerk id, taken from the verified session token, not from the request.
CLERK_API_SIGN_IN_TOKENS = 'https://api.clerk.com/v1/sign_in_tokens'
NATIVE_TICKET_TTL_SECONDS = 60
# One Clerk call per account per window per worker, like billing refresh.
NATIVE_TICKET_COOLDOWN = 5
_NATIVE_TICKET_LAST = {}   # clerk_user_id -> monotonic time of the last mint


def _clerk_sign_in_token(clerk_user_id):
    """A fresh Clerk sign-in token for this Clerk account. Raises on anything
    but a clean answer. A seam: tests replace it."""
    if not CLERK_SECRET_KEY:
        raise RuntimeError('CLERK_SECRET_KEY is not set')
    body = json.dumps({'user_id': clerk_user_id,
                       'expires_in_seconds': NATIVE_TICKET_TTL_SECONDS}).encode()
    req = Request(CLERK_API_SIGN_IN_TOKENS, data=body, method='POST',
                  headers={'Authorization': f'Bearer {CLERK_SECRET_KEY}',
                           'Content-Type': 'application/json',
                           'Accept': 'application/json',
                           'User-Agent': 'platoon-accountability/1.0'})
    with urlopen(req, timeout=CLERK_API_TIMEOUT) as resp:
        token = (json.load(resp) or {}).get('token')
    if not token:
        raise RuntimeError('Clerk returned no sign-in token')
    return token


@app.route('/api/auth/native-ticket', methods=['POST'])
@login_required
def native_ticket():
    clerk_user_id = g.current_user.get('clerk_user_id')
    if not clerk_user_id:
        return jsonify({'error': 'This account is not linked to a sign-in.'}), 409
    now = time.monotonic()
    wait = NATIVE_TICKET_COOLDOWN - (now - _NATIVE_TICKET_LAST.get(clerk_user_id, -NATIVE_TICKET_COOLDOWN))
    if wait > 0:
        resp = jsonify({'error': 'Signing in to the app a moment ago. Try again in a few seconds.'})
        resp.headers['Retry-After'] = str(int(wait) + 1)
        return resp, 429
    _NATIVE_TICKET_LAST[clerk_user_id] = now
    try:
        ticket = _clerk_sign_in_token(clerk_user_id)
    except Exception as exc:
        app.logger.warning('native ticket: Clerk unreachable for %s: %s', clerk_user_id, exc)
        return jsonify({'error': 'Sign-in is unavailable right now. Try again in a moment.'}), 503
    log_action('NATIVE_SIGNIN', 'Signed in to the iOS app')
    return jsonify({'ticket': ticket})


@app.route('/api/logout', methods=['POST'])
def logout():
    return jsonify({'success': True})


# ── Billing routes ──
# All three are for the account itself, attached, and none is gated by the
# 402 (/api/billing/ is exempt): they are how a locked account gets out.

def _billing_return_base():
    slug = _unit_row(get_db(), g.current_user['unit_id'])['slug']
    return f"{request.host_url.rstrip('/')}/{slug}/settings/billing"


def _ensure_stripe_customer(conn, user, row):
    """The Stripe customer for this account in the active mode, made on first
    use. The idempotency key means a double-click cannot make two."""
    existing = _stripe_customer_for_mode(row)
    if existing:
        return existing
    customer = _stripe_customer_create(
        {'email': user.get('email') or None, 'name': user.get('full_name') or user['username'],
         'metadata': {'user_id': str(user['id']), 'root_id': str(user['root_id']), 'mode': STRIPE_MODE}},
        idempotency_key=f'user:{user["id"]}:{STRIPE_MODE}')
    conn.execute('UPDATE subscriptions SET stripe_customer_id = %s, updated_at = now() WHERE user_id = %s',
                 (f'{STRIPE_MODE}:{customer.id}', user['id']))
    g.billing_row['stripe_customer_id'] = f'{STRIPE_MODE}:{customer.id}'
    return customer.id


@app.route('/api/billing/extend', methods=['POST'])
@attached_required
def billing_extend():
    b = g.billing
    if not b or not b['extension_available'] or b['state'] not in ('TRIAL', 'GRACE', 'LOCKED'):
        return jsonify({'error': 'The trial extension is not available.'}), 409
    conn = get_db()
    now = billing_rules.utcnow()
    # In trial the end moves by 7 days; in grace (or just locked) it runs from now.
    ends = max(g.billing_row['trial_ends_at'] or now, now) + billing_rules.EXTENSION_DAYS * billing_rules.DAY
    cur = conn.execute('UPDATE subscriptions SET extended_at = %s, trial_ends_at = %s, updated_at = now() '
                       'WHERE user_id = %s AND extended_at IS NULL', (now, ends, g.current_user['id']))
    if cur.rowcount == 0:
        return jsonify({'error': 'The trial extension has already been used.'}), 409
    # The extension is spent for this login, not just this row.
    _record_trial(conn, g.current_user, {'trial_started_at': g.billing_row['trial_started_at'],
                                         'trial_ends_at': ends, 'extended_at': now})
    log_action('BILLING_EXTEND', f'trial extended {billing_rules.EXTENSION_DAYS} days to {ends.isoformat()}')
    _load_billing(g.current_user)
    return jsonify({'billing': _billing_payload()})


@app.route('/api/billing/checkout', methods=['POST'])
@attached_required
def billing_checkout():
    if not STRIPE_ENABLED:
        return jsonify({'error': 'Billing is not configured on this instance.'}), 503
    # A stale tab or a Back onto the pricing screen would otherwise open a
    # second Checkout on the same card: the supersede rule adopts the newer
    # subscription and the older one keeps charging. Changing a live plan is
    # the portal's job.
    if g.billing and g.billing['subscribed']:
        return jsonify({'error': 'This account already has a subscription. '
                                 'Change or cancel it in the billing portal.'}), 409
    key = (request.get_json(silent=True) or {}).get('lookup_key')
    price = next((p for p in _prices_cached() if p['lookup_key'] == key), None)
    if not price:
        return jsonify({'error': 'Unknown plan.'}), 400
    conn = get_db()
    user = g.current_user
    customer_id = _ensure_stripe_customer(conn, user, g.billing_row)
    base = _billing_return_base()
    session = _stripe_checkout({
        'mode': 'subscription', 'customer': customer_id,
        'line_items': [{'price': price['id'], 'quantity': 1}],
        'client_reference_id': str(user['id']),
        'metadata': {'user_id': str(user['id']), 'root_id': str(user['root_id']), 'mode': STRIPE_MODE},
        'subscription_data': {'metadata': {'user_id': str(user['id'])}},
        'success_url': f'{base}?billing=success', 'cancel_url': base,
    })
    log_action('BILLING_CHECKOUT_STARTED', f'{key} by {user["username"]}')
    return jsonify({'url': session.url})


@app.route('/api/billing/portal', methods=['POST'])
@attached_required
def billing_portal():
    if not STRIPE_ENABLED:
        return jsonify({'error': 'Billing is not configured on this instance.'}), 503
    customer_id = _stripe_customer_for_mode(g.billing_row)
    if not customer_id:
        return jsonify({'error': 'No billing account yet. Choose a plan first.'}), 409
    params = {'customer': customer_id, 'return_url': _billing_return_base()}
    flow = _portal_flow((request.get_json(silent=True) or {}).get('intent'), g.billing_row)
    if flow:
        # A deep link straight to one task. The portal's configuration decides
        # which flows exist, so a refused flow falls back to the portal's front
        # page rather than leaving the button dead.
        try:
            return jsonify({'url': _stripe_portal({**params, 'flow_data': flow}).url})
        except Exception as exc:
            app.logger.warning('portal flow %s refused, opening the portal instead: %s', flow['type'], exc)
    session = _stripe_portal(params)
    return jsonify({'url': session.url})


def _portal_flow(intent, row):
    """The portal flow_data for one of the Billing page's buttons, or None for
    the portal's front page. The subscription id is always ours, never the
    request's."""
    if intent == 'payment_method':
        return {'type': 'payment_method_update'}
    sub_id = (row or {}).get('stripe_subscription_id')
    if not sub_id or not (g.billing or {}).get('subscribed'):
        return None
    if intent == 'cancel' and not (row or {}).get('cancel_at_period_end'):
        return {'type': 'subscription_cancel', 'subscription_cancel': {'subscription': sub_id}}
    if intent == 'plan':
        return {'type': 'subscription_update', 'subscription_update': {'subscription': sub_id}}
    return None


@app.route('/api/billing/details', methods=['GET'])
@attached_required
def billing_details():
    """Everything the Billing page shows beyond /api/me's verdict: the plan the
    account is on, the card on file and the invoice history. Exempt from the
    402 like every /api/billing/ route. Card and invoices come from Stripe per
    view (cached briefly) and are reduced to display fields here — brand,
    last four, expiry; dates, amounts, status and Stripe's own https links —
    so nothing else Stripe returns ever reaches the page."""
    out = {'billing': _billing_payload(), 'plan': None, 'card': None, 'invoices': [], 'stripe_error': False}
    row = g.billing_row
    if row is None:
        return jsonify(out)
    key = row.get('stripe_price_lookup_key')
    plan = next((p for p in _prices_cached() if p['lookup_key'] == key), None) if key else None
    if plan:
        out['plan'] = {k: v for k, v in plan.items() if k != 'id'}
    customer_id = _stripe_customer_for_mode(row) if STRIPE_ENABLED else None
    if customer_id:
        out.update(_billing_details_cached(customer_id, str(row.get('updated_at'))))
    return jsonify(out)


# One Stripe list call per account per worker per window, whoever asks.
# ponytail: per-worker dict, so gunicorn -w 2 allows two calls a window;
# move it into the subscriptions row if that ever matters.
BILLING_REFRESH_COOLDOWN = 10
_BILLING_REFRESH_LAST = {}   # user_id -> monotonic time of the last Stripe read


def _pick_subscription(subs, stored):
    """The one subscription a refresh reconciles against, or None. Open
    beats past_due beats the rest (an abandoned Checkout leaves an
    `incomplete` row ahead of the live one, and newest is not most relevant);
    among equals the one already stored wins, so a refresh never swaps a live
    subscription for a second one; after that, Stripe's newest first."""
    def rank(s):
        return (s.get('status') not in billing_rules.OPEN_STATUSES, s.get('status') != 'past_due',
                s.get('id') != stored)
    return min(subs, key=rank) if subs else None


@app.route('/api/billing/refresh', methods=['POST'])
@attached_required
def billing_refresh():
    """Ask Stripe what it holds, for when the webhook never arrived.

    A delivery lost for good (the endpoint down past Stripe's retry window, a
    rotated signing secret) left the row wrong for ever, and there is no
    background worker to notice. This reads the stored customer's
    subscriptions and writes through _apply_stripe exactly as the webhook
    does, so billing_apply_stripe's supersede and past_due guards still hold.
    The synthetic event is not a customer.subscription.created, so a refresh
    never cancels anything at Stripe. And if the row changed while Stripe was
    being asked — a webhook landed — the webhook's newer write stands."""
    if not STRIPE_ENABLED:
        return jsonify({'error': 'Billing is not configured on this instance.'}), 503
    user = g.current_user
    customer_id = _stripe_customer_for_mode(g.billing_row)
    if not customer_id:
        return jsonify({'error': 'No billing account yet. Choose a plan first.'}), 409
    now = time.monotonic()
    wait = BILLING_REFRESH_COOLDOWN - (now - _BILLING_REFRESH_LAST.get(user['id'], -BILLING_REFRESH_COOLDOWN))
    if wait > 0:
        resp = jsonify({'error': 'Checked with Stripe a moment ago. Try again in a few seconds.'})
        resp.headers['Retry-After'] = str(int(wait) + 1)
        return resp, 429
    _BILLING_REFRESH_LAST[user['id']] = now
    try:
        subs = _stripe_subscription_list(customer_id)
    except Exception as exc:
        app.logger.warning('billing refresh: Stripe unreachable for %s: %s', customer_id, exc)
        return jsonify({'error': 'Stripe is unreachable. Try again in a moment.'}), 503
    conn = get_db()
    stored = g.billing_row.get('stripe_subscription_id')
    sub = _pick_subscription(subs, stored)
    # More than one live subscription means one card is carrying two — a
    # second Checkout whose `created` never arrived. Cancelling is the
    # webhook's call alone (only an event type says which one is new), so
    # this only makes sure an operator hears about it and can cancel by hand.
    live = [x.get('id') for x in subs if x.get('status') in billing_rules.OPEN_STATUSES + ('past_due',)]
    if len(live) > 1:
        app.logger.error('billing refresh: customer %s has %d live subscriptions %s (stored %s, kept %s)',
                         customer_id, len(live), live, stored, sub.get('id'))
        log_action('BILLING_DUPLICATE', f'Stripe has {len(live)} live subscriptions: {", ".join(live)} '
                                        f'(kept {sub.get("id")}); cancel the others at Stripe')
    # Locked until this request commits, so no webhook can land between the
    # check and the write; a changed updated_at means one landed during the
    # Stripe call, and what it wrote is newer than what we read.
    current = conn.execute('SELECT updated_at FROM subscriptions WHERE user_id = %s FOR UPDATE',
                           (user['id'],)).fetchone()
    raced = current is None or current['updated_at'] != g.billing_row['updated_at']
    if sub is not None and not raced:
        _apply_stripe(conn, {'id': f'refresh:{user["id"]}', 'type': 'billing.refresh'},
                      customer=customer_id, **_subscription_fields(sub))
        _load_billing(user)
    elif raced:
        _load_billing(user)
    # Worded as the read it is: _apply_stripe audits the write itself, and
    # only when its guards let it through.
    log_action('BILLING_REFRESH', f'Stripe reports: {sub.get("status") if sub else "no subscription"}'
               + (' (a webhook landed first; kept it)' if raced else ''))
    return jsonify({'billing': _billing_payload(), 'found': sub is not None})


# ── The webhook ──
# Stripe is the caller: no session, no tenant, the signature is the auth.
# Deliberately undecorated (tests/test_smoke.py lists it in PUBLIC_API). Every
# database write goes through the billing_* SECURITY DEFINER functions; the
# only thing done as the tenant is the audit row, after set_tenant() on the
# root the customer was found in.

SUBSCRIPTION_EVENTS = ('customer.subscription.created', 'customer.subscription.updated',
                       'customer.subscription.deleted')


def _subscription_fields(obj):
    """The columns a subscription object carries. The webhook and
    /api/billing/refresh both read a subscription through here, so the two
    can never drift apart on where they looked."""
    items = ((obj.get('items') or {}).get('data') or [])
    first = items[0] if items else {}
    price = first.get('price') or {}
    # API versions before 2025-03 put current_period_end on the
    # subscription; since then it is on each item.
    return {'subscription': obj.get('id'), 'status': obj.get('status'),
            'lookup_key': price.get('lookup_key'),
            'period_end': obj.get('current_period_end') or first.get('current_period_end'),
            'cancel_at_period_end': bool(obj.get('cancel_at_period_end'))}


@app.route('/api/billing/webhook', methods=['POST'])
def billing_webhook():
    if not (STRIPE_ENABLED and STRIPE_WEBHOOK_SECRET):
        return jsonify({'error': 'Billing is not configured on this instance.'}), 503
    if (request.content_length or 0) > WEBHOOK_MAX_BYTES:
        return jsonify({'error': 'Payload too large.'}), 413
    # A bounded read, not get_data(): the check above trusts Content-Length,
    # and a chunked request does not send one. MAX_CONTENT_LENGTH is not set
    # app-wide, so this unauthenticated route would otherwise read whatever it
    # is handed. One byte over the cap is enough to know it is over.
    payload = request.stream.read(WEBHOOK_MAX_BYTES + 1)
    if len(payload) > WEBHOOK_MAX_BYTES:
        return jsonify({'error': 'Payload too large.'}), 413
    try:
        # construct_event is the signature check (HMAC + 300 s timestamp
        # tolerance). Its StripeObject return is not dict-like in
        # stripe-python >= 12, so the now-verified payload is read back as
        # plain JSON; construct_event has already parsed it once, so this
        # cannot fail on anything that got past the signature.
        stripe.Webhook.construct_event(payload, request.headers.get('Stripe-Signature', ''), STRIPE_WEBHOOK_SECRET)
    except Exception:
        app.logger.warning('stripe webhook: bad signature from %s', request.remote_addr)
        return jsonify({'error': 'Bad signature.'}), 400
    event = json.loads(payload)
    if bool(event.get('livemode')) != (STRIPE_MODE == 'live'):
        return jsonify({'ignored': 'other mode'})
    conn = get_db()
    fresh = conn.execute('SELECT billing_record_event(%s) AS fresh', (event['id'],)).fetchone()['fresh']
    if not fresh:
        return jsonify({'replay': True})
    # A handler that raises becomes a 500 through errorhandler(Exception), and
    # _close_db() rolls the transaction back — including the event record
    # above — so Stripe's retry is handled, not mistaken for a replay.
    _handle_stripe_event(conn, event)
    return jsonify({'ok': True})


def _handle_stripe_event(conn, event):
    obj = event['data']['object']
    kind = event['type']
    if kind in SUBSCRIPTION_EVENTS:
        _apply_stripe(conn, event, customer=obj.get('customer'), **_subscription_fields(obj))
    elif kind == 'invoice.payment_failed':
        # The subscription this invoice is for: a plain id on API versions
        # before 2025-03, under parent.subscription_details since, and absent
        # on a one-off invoice. Without it the apply guard cannot tell a live
        # subscription's failed payment from a late delivery for one the
        # account has already cancelled, and past_due is an OPEN state — a
        # stray invoice would re-open a cancelled account.
        sub = obj.get('subscription')
        if not isinstance(sub, str):
            sub = ((obj.get('parent') or {}).get('subscription_details') or {}).get('subscription')
        if not isinstance(sub, str) or not sub:
            # Nothing to check the stored subscription against: passing NULL
            # makes billing_apply_stripe's `p_subscription IS NULL OR ...`
            # guard true by construction, and past_due is an OPEN, subscribed
            # state — a one-off invoice would then hold an account open past
            # its trial. The subscription events carry the truth anyway.
            app.logger.warning('stripe event %s: invoice.payment_failed names no subscription, ignored',
                               event['id'])
            return
        _apply_stripe(conn, event, customer=obj.get('customer'),
                      subscription=sub, status='past_due',
                      lookup_key=None, period_end=None, cancel_at_period_end=None)
    elif kind == 'invoice.paid':
        _audit_for_customer(conn, obj.get('customer'), 'BILLING_PAID', f'invoice {obj.get("id")} paid')
    # checkout.session.completed and everything else: acknowledged, ignored —
    # the subscription events carry the truth.


def _audit_for_customer(conn, customer, action, details):
    customer = customer.get('id') if isinstance(customer, dict) else customer
    target = conn.execute('SELECT * FROM billing_find_by_customer(%s)', (f'{STRIPE_MODE}:{customer}',)).fetchone()
    if not target:
        app.logger.warning('stripe event for unknown customer %s (%s)', customer, action)
        return None
    set_tenant(conn, target['root_id'])
    log_action(action, details)
    return target


def _apply_stripe(conn, event, customer, subscription, status, lookup_key, period_end, cancel_at_period_end):
    # An expanded customer arrives as the object, not the id.
    customer = customer.get('id') if isinstance(customer, dict) else customer
    cid = f'{STRIPE_MODE}:{customer}'
    target = conn.execute('SELECT * FROM billing_find_by_customer(%s)', (cid,)).fetchone()
    if not target:
        app.logger.warning('stripe event %s for unknown customer %s', event['id'], customer)
        return
    ends = datetime.fromtimestamp(period_end, timezone.utc) if period_end else None
    applied = conn.execute('SELECT billing_apply_stripe(%s, %s, %s, %s, %s, %s) AS user_id',
                           (cid, subscription, status, lookup_key, ends, cancel_at_period_end)).fetchone()['user_id']
    if applied is None:
        # The function's own guards refused it: a late delivery for a
        # subscription this account has replaced, or a failed invoice for one
        # it has already cancelled. Nothing changed, so nothing is audited —
        # an audit row for a write that did not happen is a lie the support
        # desk would act on.
        app.logger.warning('stripe event %s for customer %s not applied (superseded or refused)',
                           event['id'], customer)
        return
    # One account, one live subscription: a second Checkout completing is the
    # case this exists for, so only `created` may cancel. billing_apply_stripe
    # adopts ANY id on an active/trialing status (A14, deliberate), and Stripe
    # does not order deliveries — a retried `updated` for an older
    # subscription, arriving after the new one's `created`, adopts the old id,
    # and cancelling on that would kill the subscription just paid for.
    # Best effort: the adoption has already happened and a Stripe outage must
    # not undo it.
    superseded = None
    if (event['type'] == 'customer.subscription.created' and subscription
            and target['stripe_subscription_id'] and target['stripe_subscription_id'] != subscription):
        try:
            _stripe_cancel(target['stripe_subscription_id'])
            superseded = target['stripe_subscription_id']
        except Exception as exc:
            app.logger.error('could not cancel superseded Stripe subscription %s: %s',
                             target['stripe_subscription_id'], exc)
    if status in billing_rules.OPEN_STATUSES:
        action = 'BILLING_ACTIVE'
    elif status == 'past_due':
        action = 'BILLING_PAST_DUE'
    elif status in billing_rules.LOCKED_STATUSES:
        action = 'BILLING_CANCELLED'
    else:
        action = 'BILLING_STATUS'
    set_tenant(conn, target['root_id'])
    log_action(action, f'stripe {event["type"]}: {status}' + (f', cancel at period end' if cancel_at_period_end else ''))
    if superseded:
        log_action('BILLING_CANCELLED', f'superseded subscription {superseded} cancelled at Stripe')


@app.route('/api/me', methods=['GET'])
@login_required
def me():
    return jsonify({**_user_json(get_db(), g.current_user),
                    'invited_by': _invited_by(get_db(), g.current_user),
                    'platform_admin': _platform_admin_flag(g.current_user),
                    'quick_add': _quick_add_on(g.current_user),
                    'billing': _billing_payload()})


# ── Platform operator dashboard ──
# The only cross-tenant read surface in the app. It declares no tenant and
# every number in it comes from sql/admin_functions.sql, which is where the
# rule about what may and may not be exposed is written down.

@app.route('/api/admin/overview', methods=['GET'])
@platform_admin_required
def admin_overview():
    conn = get_db()
    # No tenant, so this is FALLBACK_TZ — the same coarse clock auth_invite()
    # is filtered on before a tenant is known. Invite expiry stamps are written
    # in each tenant's own zone, so "pending" here can be a few hours out at
    # the edges; it is a dashboard count, not a gate.
    now_stamp = app_stamp()
    totals = conn.execute('SELECT * FROM admin_totals(%s)', (now_stamp,)).fetchone()
    orgs = conn.execute('SELECT * FROM admin_organizations(%s)', (now_stamp,)).fetchall()
    # 500, not 25: the dashboard is a directory now and filters client side.
    # admin_recent_users caps itself at 2000, so this is the real limit.
    recent = conn.execute('SELECT * FROM admin_recent_users(%s)', (500,)).fetchall()
    # Billing per account, computed here with the same pure rule the gate
    # uses. For this display an account whose stored email is the operator's
    # counts as comped; the real verdict is still Clerk's, on the gate.
    now = billing_rules.utcnow()
    states = {}
    counts = {'billing_trial': 0, 'billing_grace': 0, 'billing_locked': 0, 'billing_active': 0, 'billing_comped': 0}
    bucket = {'TRIAL': 'billing_trial', 'GRACE': 'billing_grace', 'LOCKED': 'billing_locked',
              'ACTIVE': 'billing_active', 'PAST_DUE': 'billing_active', 'COMPED': 'billing_comped'}
    # The same three passes over one read: the instance-wide counts, the same
    # counts again per organization, and the paying accounts per plan.
    per_org = {}
    plan_counts = {k: 0 for k in PRICE_LOOKUP_KEYS}
    watch = {'past_due': [], 'cancelling': [], 'trial_ending': [], 'locked': []}
    billing_rows = conn.execute('SELECT * FROM admin_billing_rows()').fetchall()
    for b in billing_rows:
        admin = (b['email'] or '').strip().lower() in PLATFORM_ADMIN_EMAILS
        s = billing_rules.billing_state(dict(b), now, default_on=BILLING_DEFAULT_ON, platform_admin=admin,
                                        enabled=STRIPE_ENABLED)
        states[b['user_id']] = (s['state'], b['billing_mode'])
        counts[bucket[s['state']]] += 1
        org = per_org.setdefault(b['root_id'], dict.fromkeys(counts, 0))
        org[bucket[s['state']]] += 1
        # Only a genuinely paying account counts toward revenue: COMPED and
        # TRIAL can both carry a stale lookup key from a cancelled run.
        if s['subscribed'] and b['stripe_price_lookup_key'] in plan_counts:
            plan_counts[b['stripe_price_lookup_key']] += 1
        # The operator's four "look at this" buckets. Email only — the same
        # field the users table already shows.
        if b['stripe_status'] == 'past_due':
            watch['past_due'].append(b['email'])
        if b['cancel_at_period_end']:
            watch['cancelling'].append(b['email'])
        if s['state'] == 'LOCKED':
            watch['locked'].append(b['email'])
        if s['state'] in ('TRIAL', 'GRACE') and (s['days_left'] or 99) <= 3:
            watch['trial_ending'].append(b['email'])
    # Monthly recurring revenue in cents, from whatever Stripe says the prices
    # are right now -- no amount is stored here either (see admin_functions.sql).
    # An annual plan contributes a twelfth of its price per month.
    by_key = {p['lookup_key']: p for p in _prices_cached()}
    mrr_cents = 0
    for key, n in plan_counts.items():
        price = by_key.get(key)
        if not price:
            continue
        monthly = price['amount'] / 12 if price['interval'] == 'year' else price['amount']
        mrr_cents += monthly * n
    revenue = {
        'mrr_cents': round(mrr_cents), 'arr_cents': round(mrr_cents * 12),
        'currency': (next(iter(by_key.values()))['currency'] if by_key else 'usd'),
        'plans': [{'lookup_key': k, 'subscribers': plan_counts[k],
                   'amount': (by_key.get(k) or {}).get('amount'),
                   'interval': (by_key.get(k) or {}).get('interval')}
                  for k in PRICE_LOOKUP_KEYS],
        'prices_available': len(by_key) == len(PRICE_LOOKUP_KEYS),
    }
    # log_action() writes to audit_log, which is a tenant table and needs a
    # tenant; this read belongs to no tenant. The process log is the only place
    # it can be recorded, and the token's sub is the only identifier worth
    # recording — never an address out of the request.
    app.logger.info('platform admin overview read by %s', g.auth_claims.get('sub'))
    return jsonify({
        'totals': {**dict(totals), **counts},
        'revenue': revenue,
        'watchlist': {k: sorted(v) for k, v in watch.items()},
        'organizations': [{**dict(r), 'billing': per_org.get(r['org_id'], dict.fromkeys(counts, 0))}
                          for r in orgs],
        'recent_users': [{**dict(r), 'billing_state': states.get(r['user_id'], (None, None))[0],
                          'billing_mode': states.get(r['user_id'], (None, None))[1]} for r in recent],
        'generated_at': now_stamp,
    })


@app.route('/api/admin/organizations/<int:org_id>', methods=['GET'])
@platform_admin_required
def admin_organization_detail(org_id):
    """One organization's structure and accounts, for the drill-down.

    Fetched on demand rather than folded into /api/admin/overview: the unit
    tree of every tenant in one payload is a cross-tenant structure dump that
    an operator looking at one organization never asked for, and it grows with
    the instance while the overview has to stay one screen.

    Still structure and accounts only -- the unit rows carry a personnel COUNT
    and never a personnel row. See the rule at the top of sql/admin_functions.sql.
    """
    conn = get_db()
    units = conn.execute('SELECT * FROM admin_org_units(%s)', (org_id,)).fetchall()
    if not units:
        # No root unit with that id. 404 rather than an empty page: an id that
        # names nothing and an id that names a child unit are the same mistake.
        return jsonify({'error': 'Not found'}), 404
    now = billing_rules.utcnow()
    rows = conn.execute('SELECT * FROM admin_billing_rows()').fetchall()
    people = []
    for b in rows:
        if b['root_id'] != org_id:
            continue
        admin = (b['email'] or '').strip().lower() in PLATFORM_ADMIN_EMAILS
        s = billing_rules.billing_state(dict(b), now, default_on=BILLING_DEFAULT_ON,
                                        platform_admin=admin, enabled=STRIPE_ENABLED)
        people.append({
            'user_id': b['user_id'], 'email': b['email'], 'billing_mode': b['billing_mode'],
            'billing_state': s['state'], 'days_left': s['days_left'],
            'subscribed': s['subscribed'], 'plan': b['stripe_price_lookup_key'],
            # 'status', not 'stripe_status': the STATUS WORD is allowed here
            # (see sql/admin_functions.sql) but the literal string "stripe"
            # never appears in an admin payload, which is what
            # test_admin_overview_counts_and_labels_billing asserts as a blunt
            # tripwire against an id slipping in. Keep the payload passing it.
            'status': b['stripe_status'],
            'cancel_at_period_end': b['cancel_at_period_end'],
            'trial_ends_at': s['trial_ends_at'], 'current_period_end': s['current_period_end'],
        })
    people.sort(key=lambda r: (r['email'] or '').lower())
    app.logger.info('platform admin read organization %s by %s', org_id, g.auth_claims.get('sub'))
    return jsonify({'org_id': org_id, 'units': [dict(u) for u in units], 'accounts': people})


@app.route('/api/admin/users/<int:user_id>/billing_mode', methods=['PUT'])
@platform_admin_required
def admin_set_billing_mode(user_id):
    mode = (request.get_json(silent=True) or {}).get('mode')
    if mode not in billing_rules.MODES:
        return jsonify({'error': 'mode must be default, comped or billed'}), 400
    conn = get_db()
    sub = g.auth_claims.get('sub')
    row = conn.execute('SELECT billing_set_mode(%s, %s, %s) AS root_id', (user_id, mode, sub)).fetchone()
    if not row or row['root_id'] is None:
        return jsonify({'error': 'Not found'}), 404
    # The audit row belongs to that account's tenant; the write itself went
    # through the definer function and needed none.
    set_tenant(conn, row['root_id'])
    log_action('BILLING_COMP', f'user {user_id} billing_mode set to {mode} by the platform admin')
    app.logger.info('platform admin %s set billing_mode=%s for user %s', sub, mode, user_id)
    return jsonify({'user_id': user_id, 'billing_mode': mode})


@app.route('/api/admin/users/<int:user_id>/unit', methods=['PUT'])
@platform_admin_required
def admin_move_user_route(user_id):
    """Attach any account to any unit, across organizations. The rule is
    admin_move_user() in sql/admin_functions.sql; this is its only caller."""
    unit_id = (request.get_json(silent=True) or {}).get('unit_id')
    if not isinstance(unit_id, int) or isinstance(unit_id, bool):
        return jsonify({'error': 'unit_id is required'}), 400
    conn = get_db()
    sub = g.auth_claims.get('sub')
    row = conn.execute('SELECT * FROM admin_move_user(%s, %s)', (user_id, unit_id)).fetchone()
    if row['outcome'] == 'not_found':
        return jsonify({'error': 'Not found'}), 404
    if row['outcome'] == 'last_owner':
        return jsonify({'error': 'That account is the only owner of an organization that still has '
                                 'other accounts or personnel. Make someone else an owner there first.'}), 409
    # One audit row in each organization it touched: the one they left has as
    # much right to know as the one they joined.
    for root in sorted({r for r in (row['old_root'], row['new_root']) if r is not None}):
        set_tenant(conn, root)
        log_action('ADMIN_MOVE_USER', f'user {user_id} moved to unit {unit_id} by the platform admin')
    app.logger.info('platform admin %s moved user %s to unit %s', sub, user_id, unit_id)
    return jsonify({'user_id': user_id, 'unit_id': unit_id, 'root_id': row['new_root']})


# ── User management ──
# RLS keeps a caller inside their own root. Reading the account list is
# org-wide; every write is also bounded by current_subtree()/can_access().

@app.route('/api/users', methods=['GET'])
@attached_required
def get_users():
    """Every account in the organization, not just the caller's subtree.

    Accounts are org-wide readable (who leads which unit is not soldier data);
    RLS still bounds this to the caller's own tenant. Writes stay subtree-gated,
    and `editable` mirrors update_user()'s own gates so the UI never offers an
    edit the server would refuse. Rows come in unit-tree order (depth-first,
    siblings by name — how the page groups them), owners first within a unit.
    """
    conn = get_db()
    order = {}
    units = conn.execute('SELECT id, parent_id, name FROM units').fetchall()
    kids = {}
    for u in sorted(units, key=lambda u: u['name'].lower()):
        kids.setdefault(u['parent_id'], []).append(u['id'])
    stack = list(reversed(kids.get(None, [])))
    while stack:
        uid = stack.pop()
        order[uid] = len(order)
        stack.extend(reversed(kids.get(uid, [])))
    rows = conn.execute(
        "SELECT * FROM users WHERE clerk_user_id != '' AND unit_id IS NOT NULL").fetchall()
    owner = is_owner(g.current_user)
    active_owners = _active_owner_count(conn)
    rows = sorted(rows, key=lambda r: (order.get(r['unit_id'], len(order)), r['role'] != 'owner',
                                       (r['full_name'] or r['username'] or '').lower()))
    return jsonify([{**_user_json(conn, dict(r)),
                     'active_owner_count': active_owners,
                     'can_toggle_active': owner and can_access(r['unit_id'])
                         and r['id'] != g.current_user['id']
                         and not (r['is_active'] and r['role'] == 'owner' and active_owners <= 1),
                     'editable': can_access(r['unit_id']) and (r['role'] != 'owner' or owner)}
                    for r in rows])


@app.route('/api/users/<int:user_id>', methods=['PUT'])
@attached_required
def update_user(user_id):
    data = request.get_json() or {}
    conn = get_db()
    target = conn.execute("SELECT * FROM users WHERE id = %s AND clerk_user_id != ''", (user_id,)).fetchone()
    if target is None or not can_access(target['unit_id']):
        return jsonify({'error': 'Not found'}), 404
    if 'is_active' in data:
        if not isinstance(data['is_active'], bool):
            return jsonify({'error': 'is_active must be true or false.'}), 400
        if not is_owner(g.current_user):
            return jsonify({'error': 'Only an owner can deactivate or reactivate accounts.'}), 403
        if user_id == g.current_user['id'] and not data['is_active']:
            return jsonify({'error': 'Cannot deactivate your own account.'}), 400
    # An owner's row may only be changed by an owner. Granting owner was
    # already owner-only, but *taking it away* was not: a root-attached leader
    # could demote every owner (or rename one past recognition) and brick the
    # tenant, because nobody left could ever grant owner back.
    if target['role'] == 'owner' and {'role', 'unit_id', 'username'} & set(data) \
            and not is_owner(g.current_user):
        return jsonify({'error': 'Only an owner can change an owner.'}), 403
    fields, values = [], []
    if 'is_active' in data:
        fields.append('is_active = %s'); values.append(data['is_active'])
    new_unit = target['unit_id']
    if 'unit_id' in data:
        if not can_access(data['unit_id']):
            return jsonify({'error': 'Forbidden'}), 403
        new_unit = int(data['unit_id'])
        fields.append('unit_id = %s'); values.append(new_unit)
    if 'role' in data:
        if data['role'] not in ROLES:
            return jsonify({'error': 'role must be owner or leader'}), 400
        if data['role'] == 'owner' and not is_owner(g.current_user):
            return jsonify({'error': 'Only an owner can grant owner.'}), 403
        fields.append('role = %s'); values.append(data['role'])
    # Checked on the role the row ENDS with, so a unit_id alone cannot carry
    # an owner down the tree.
    if data.get('role', target['role']) == 'owner' and new_unit != g.current_user['root_id']:
        return jsonify({'error': 'owner is a root role; attach the user at the root first, '
                                 'or make them a leader to move them below it.'}), 400
    if 'username' in data:
        username = data['username'].strip() if isinstance(data['username'], str) else ''
        if not username:
            return jsonify({'error': 'Username is required.'}), 400
        fields.append('username = %s'); values.append(username)
    if not fields:
        return jsonify({'error': 'Nothing to update'}), 400
    # The other half of the same brick: the last owner may not demote himself
    # or walk off the root. Owner is granted only by an owner, so a root with
    # none is a root nobody can ever administer again.
    if target['role'] == 'owner' and target['is_active'] and target['unit_id'] == _root() \
            and (data.get('role', 'owner') != 'owner' or new_unit != _root()
                 or not data.get('is_active', target['is_active'])):
        if _active_owner_count(conn) <= 1:
            return jsonify({'error': 'The organization must keep at least one active owner.'}), 400
    values.append(user_id)
    try:
        conn.execute(f'UPDATE users SET {", ".join(fields)} WHERE id = %s', values)
        if 'role' in data or 'unit_id' in data:
            log_action('ROLE_CHANGE', f'{target["username"]}: unit {new_unit}, role {data.get("role", target["role"])}', new_unit)
        if 'is_active' in data and data['is_active'] != target['is_active']:
            log_action('ACCOUNT_REACTIVATE' if data['is_active'] else 'ACCOUNT_DEACTIVATE',
                       f'{target["username"]}: account {"reactivated" if data["is_active"] else "deactivated"}; billing unchanged', new_unit)
        row = conn.execute('SELECT * FROM users WHERE id = %s', (user_id,)).fetchone()
        return jsonify({**_user_json(conn, dict(row)), 'active_owner_count': _active_owner_count(conn)})
    except psycopg.errors.UniqueViolation:
        return jsonify({'error': 'Username already exists'}), 409


@app.route('/api/users/<int:user_id>', methods=['DELETE'])
@owner_required
def delete_user(user_id):
    if user_id == g.current_user['id']:
        return jsonify({'error': 'Cannot delete your own account'}), 400
    conn = get_db()
    target = conn.execute("SELECT * FROM users WHERE id = %s AND clerk_user_id != ''", (user_id,)).fetchone()
    if target is None or not can_access(target['unit_id']):
        return jsonify({'error': 'Not found'}), 404
    if target['role'] == 'owner' and target['is_active'] and _active_owner_count(conn) <= 1:
        return jsonify({'error': 'The organization must keep at least one active owner.'}), 400
    # Nobody keeps paying for a deleted account: cancel at Stripe first, best
    # effort. The row is this tenant's (RLS), so a cross-tenant id finds nothing.
    sub = conn.execute('SELECT stripe_subscription_id, stripe_customer_id FROM subscriptions WHERE user_id = %s',
                       (user_id,)).fetchone()
    if sub and sub['stripe_subscription_id'] and _stripe_customer_for_mode(sub):
        try:
            _stripe_cancel(sub['stripe_subscription_id'])
            log_action('BILLING_CANCELLED', f'user {user_id} deleted; Stripe subscription cancelled')
        except Exception as exc:
            app.logger.error('could not cancel Stripe subscription %s for deleted user %s: %s',
                             sub['stripe_subscription_id'], user_id, exc)
    # RLS hides another root's users, so a cross-tenant id deletes nothing and
    # used to answer 200 — which told the caller the row had been theirs.
    cur = conn.execute("DELETE FROM users WHERE id = %s AND clerk_user_id != ''", (user_id,))
    if cur.rowcount == 0:
        return jsonify({'error': 'Not found'}), 404
    log_action('DELETE_USER', f'Removed {target["username"]} ({target["role"]})', target['unit_id'])
    return jsonify({'success': True})


# ── Invitations ──

@app.route('/api/invites', methods=['GET'])
@attached_required
def get_invites():
    conn = get_db()
    rows = conn.execute(
        'SELECT i.*, u.name AS unit_name FROM invites i LEFT JOIN units u ON u.id = i.unit_id '
        'WHERE i.unit_id = ANY(%s) ORDER BY i.created_at DESC LIMIT 50', (list(current_subtree()),)).fetchall()
    now = app_stamp()
    return jsonify([{
        'token': r['token'], 'label': r['label'], 'unit_id': r['unit_id'], 'unit_name': r['unit_name'] or '',
        'role': r['role'], 'created_by': r['created_by'], 'expires_at': r['expires_at'],
        'status': 'accepted' if r['accepted_at'] else ('expired' if r['expires_at'] <= now else 'pending'),
    } for r in rows])


@app.route('/api/invites', methods=['POST'])
@attached_required
def create_invite():
    data = request.get_json() or {}
    label = ' '.join((data.get('label') or '').split())[:80]
    role = (data.get('role') or 'leader').strip()
    unit_id = data.get('unit_id')
    if role not in ROLES:
        return jsonify({'error': 'role must be owner or leader'}), 400
    if not can_access(unit_id):
        return jsonify({'error': 'Forbidden'}), 403
    if role == 'owner' and (not is_owner(g.current_user) or int(unit_id) != g.current_user['root_id']):
        return jsonify({'error': 'Only an owner can invite an owner, and only at the root.'}), 403
    conn = get_db()
    unit = _unit_row(conn, unit_id)
    token = secrets.token_urlsafe(24)
    conn.execute(
        'INSERT INTO invites (token, label, unit_id, role, root_id, created_by, expires_at, created_at) '
        'VALUES (%s, %s, %s, %s, %s, %s, %s, %s)',
        (token, label, int(unit_id), role, unit['root_id'], g.current_user['username'],
         (app_now() + timedelta(days=INVITE_EXPIRY_DAYS)).strftime('%Y-%m-%d %H:%M:%S'), app_stamp()))
    log_action('INVITE_CREATE', f'Invited {label or "(unnamed)"} — {role} at {unit["name"]}', int(unit_id))
    return jsonify({'token': token, 'url': f'{_get_request_origin()}/invite/{token}'})


@app.route('/api/invites/<token>', methods=['DELETE'])
@attached_required
def revoke_invite(token):
    conn = get_db()
    row = conn.execute('SELECT label, unit_id FROM invites WHERE token = %s', (token,)).fetchone()
    if row is None or not can_access(row['unit_id']):
        return jsonify({'error': 'Not found'}), 404
    conn.execute('DELETE FROM invites WHERE token = %s', (token,))
    log_action('INVITE_REVOKE', f'Revoked invite for {row["label"] or "(unnamed)"}', row['unit_id'])
    return jsonify({'success': True})


@app.route('/api/invites/<token>/preview', methods=['GET'])
def preview_invite(token):
    """Unauthenticated and pre-tenant — the token is the secret, and
    auth_invite() is the front door that may read it."""
    conn = get_db()
    row = conn.execute('SELECT * FROM auth_invite(%s, %s)', (token, app_stamp())).fetchone()
    if not row:
        return jsonify({'valid': False}), 404
    set_tenant(conn, row['root_id'])
    g.tz = _tenant_timezone(conn, row['root_id']) if row['root_id'] else FALLBACK_TZ
    unit = _unit_row(conn, row['unit_id'])
    return jsonify({'valid': True, 'label': row['label'], 'unit_name': unit['name'] if unit else '',
                    'kind': unit['kind'] if unit else '', 'role': row['role']})


# ── Units ──

def _unit_row(conn, unit_id):
    if unit_id is None:
        return None
    return conn.execute('SELECT * FROM units WHERE id = %s', (unit_id,)).fetchone()


# ── Unit logo ──
# A `settings` row (unit_id, key='logo', value=base64 PNG) — no new table and no
# migration, because that is all the shape this needs. It is inherited: a unit
# with none of its own shows the nearest one above it, so a company sets one
# logo and every team under it is branded.

LOGO_KEY = 'logo'
LOGO_MAX_PX = 512           # the built-in mark is 512x512; nothing may exceed it
LOGO_MAX_BYTES = 400 * 1024
# Refuse a monstrous payload on its length alone, before base64 builds a decoded
# copy of it in memory. 4/3 with room for padding and a data: prefix.
LOGO_MAX_B64 = (LOGO_MAX_BYTES + 2) // 3 * 4 + 64
PNG_SIGNATURE = b'\x89PNG\r\n\x1a\n'
PNG_IHDR_LENGTH = b'\x00\x00\x00\x0d'      # IHDR is 13 bytes, always, by spec
PNG_IEND = b'\x00\x00\x00\x00IEND\xaeB\x60\x82'   # the whole terminating chunk
PNG_DATA_URI = 'data:image/png;base64,'


def _validate_logo_png(value):
    """(png bytes, width, height) — or ValueError carrying a sentence for the user.

    The one gate every logo passes, whether it arrived from the browser or out
    of a backup file, which is user input wearing a hat. Stdlib only: a PNG's
    size lives at a fixed offset, so there is nothing here worth an image
    library.

    What it checks: the base64 is canonical and within the byte cap; the file
    opens with the PNG signature; the FIRST chunk is an IHDR of the 13 bytes
    the spec fixes it at; the width and height in that IHDR are each 1..512;
    and the file ENDS with the IEND chunk, so nothing is stapled on behind the
    image (a PNG with a script tag after IEND is still a valid PNG to a
    browser, and would be a valid anything-else to whatever reads it next).

    What it does not check: pixel data, chunk CRCs, or any chunk between IHDR
    and IEND. This decides whether to store a blob and hand it back with
    Content-Type: image/png and nosniff, not whether it renders prettily.

    Whitespace inside the base64 is refused rather than stripped: a hand-edited
    or line-wrapped backup should lose its logo into skipped_rows loudly, not
    have this guess at what the editor meant.
    """
    if not isinstance(value, str) or not value.strip():
        raise ValueError('Send the logo as base64-encoded PNG bytes.')
    raw64 = value.strip()
    if raw64.startswith(PNG_DATA_URI):
        raw64 = raw64[len(PNG_DATA_URI):]
    too_big = (f'That image is larger than {LOGO_MAX_BYTES // 1024} KB. '
               'Save it smaller and try again.')
    if len(raw64) > LOGO_MAX_B64:
        raise ValueError(too_big)
    try:
        raw = base64.b64decode(raw64, validate=True)
    except (binascii.Error, ValueError):
        raise ValueError('That does not decode as base64. Re-upload the image.')
    if len(raw) > LOGO_MAX_BYTES:
        raise ValueError(too_big)
    # A PNG opens with the 8-byte signature, then an 8-byte chunk header, then
    # IHDR's width and height. Anything shorter than 24 bytes is lying about
    # being one, and slicing it without this check is a 500, not a refusal.
    if (len(raw) < 24 or not raw.startswith(PNG_SIGNATURE)
            or raw[8:12] != PNG_IHDR_LENGTH or raw[12:16] != b'IHDR'
            or not raw.endswith(PNG_IEND)):
        raise ValueError('That file is not a PNG. Upload a PNG image.')
    width, height = struct.unpack('>II', raw[16:24])
    if not (1 <= width <= LOGO_MAX_PX and 1 <= height <= LOGO_MAX_PX):
        raise ValueError(f'The logo must be at most {LOGO_MAX_PX} x {LOGO_MAX_PX} pixels; '
                         f'that one is {width} x {height}.')
    return raw, width, height


def _resolved_logos(conn):
    """{unit_id: {'unit_id': owner, 'v': hash, 'name': owner's name} or None}.

    Two queries for the whole tenant; the walk upward happens in Python,
    because one query per unit is how a units page becomes forty round trips.
    Resolution has to see units ABOVE the caller's own subtree — a team
    leader's sidebar shows the company's logo — which is exactly what RLS
    already scopes these two SELECTs to: the tenant, no more and no less.

    `name` travels with the logo because the owning unit is, whenever the logo
    is inherited, an ANCESTOR — and /api/units returns only the caller's own
    subtree. A client looking the owner up in what it was given would miss
    every single time and conclude there was no logo.
    """
    rows = conn.execute('SELECT id, parent_id, name FROM units').fetchall()
    parent = {r['id']: r['parent_id'] for r in rows}
    names = {r['id']: r['name'] for r in rows}
    owned = {r['unit_id']: r['v'] for r in conn.execute(
        'SELECT unit_id, substr(md5(value), 1, 12) AS v FROM settings '
        'WHERE key = %s AND unit_id IS NOT NULL', (LOGO_KEY,)).fetchall()}
    resolved = {}
    for start in parent:
        chain, cur, seen = [], start, set()
        while cur is not None and cur not in resolved and cur not in owned and cur not in seen:
            seen.add(cur)
            chain.append(cur)
            cur = parent.get(cur)
        if cur is None or cur in seen:
            found = None                       # nothing up the path (or a cycle)
        elif cur in resolved:
            found = resolved[cur]
        else:
            found = {'unit_id': cur, 'v': owned[cur], 'name': names.get(cur, '')}
        for unit_id in chain:
            resolved[unit_id] = found
        resolved.setdefault(start, found)
    return resolved


def _unit_json(row, count=None, logos=None):
    out = {k: row[k] for k in ('id', 'parent_id', 'kind', 'name', 'slug')}
    if count is not None:
        out['count'] = count
    # Always present, never guessed: a caller that skipped resolution would
    # otherwise quietly report "no logo" for a unit that has one.
    out['logo'] = (logos or {}).get(row['id'])
    return out


def _seed_root_defaults(conn, root_id, unit_id):
    """What a brand-new root starts with: the org clock and empty TDY lists."""
    conn.execute('INSERT INTO settings (root_id, unit_id, key, value) VALUES (%s, NULL, %s, %s)',
                 (root_id, TIMEZONE_KEY, FALLBACK_TZ))
    for kind in ('schools', 'locations'):
        conn.execute('INSERT INTO settings (root_id, unit_id, key, value) VALUES (%s, %s, %s, %s)',
                     (root_id, unit_id, f'tdy_{kind}', '[]'))


@app.route('/api/units', methods=['GET'])
@login_required
def list_units():
    conn = get_db()
    ids = current_subtree()
    if not ids:
        return jsonify([])
    # Today's accountability per unit for the home screen's cards, off the
    # same status cache the roster reads, so reconcile it first the way
    # GET /api/personnel does. present/unaccounted are the unit's own people;
    # the client rolls them up the tree like `count`.
    today = app_today()
    _reconcile_absences(conn, today)
    rows = conn.execute(
        'SELECT u.*, c.n, c.present, c.unaccounted FROM units u, LATERAL ('
        "  SELECT COUNT(*) AS n,"
        "         COUNT(*) FILTER (WHERE p.status = 'present' AND p.present_date = %s) AS present,"
        "         COUNT(*) FILTER (WHERE p.status = 'present' AND p.present_date IS DISTINCT FROM %s) AS unaccounted"
        '  FROM personnel p WHERE p.unit_id = u.id) c '
        'WHERE u.id = ANY(%s) ORDER BY u.parent_id NULLS FIRST, u.name', (today, today, list(ids))
    ).fetchall()
    logos = _resolved_logos(conn)
    return jsonify([dict(_unit_json(r, r['n'], logos), present=r['present'], unaccounted=r['unaccounted'])
                    for r in rows])


@app.route('/api/units', methods=['POST'])
@login_required
def create_unit():
    data = request.get_json() or {}
    name = ' '.join(data['name'].split())[:80] if isinstance(data.get('name'), str) else ''
    kind = data['kind'].strip().lower() if isinstance(data.get('kind'), str) else ''
    if not name:
        return jsonify({'error': 'Give the unit a name.'}), 400
    if kind not in UNIT_KINDS:
        return jsonify({'error': f'kind must be one of {", ".join(UNIT_KINDS)}'}), 400
    user = g.current_user
    conn = get_db()
    parent_id = data.get('parent_id')
    if parent_id is not None:
        try:
            parent_id = int(parent_id)
        except (TypeError, ValueError):
            return jsonify({'error': 'parent_id must be a unit id.'}), 400

    if parent_id is None:
        # A new root. Only someone attached nowhere may do this; an attached
        # user adds children to the tree they are in.
        if user.get('unit_id') is not None:
            return jsonify({'error': 'You already belong to a unit; add a child unit instead.'}), 400
        root_id = conn.execute('SELECT auth_create_root_unit(%s, %s, %s, %s) AS id',
                               (name, kind, slugify(name), user['id'])).fetchone()['id']
        # From here on this request IS in the new tenant.
        set_tenant(conn, root_id)
        g.current_user = dict(user, unit_id=root_id, role='owner', root_id=root_id)
        g.tz = FALLBACK_TZ
        g.pop('subtree', None)
        _seed_root_defaults(conn, root_id, root_id)
        log_action('UNIT_CREATE', f'Created {kind} "{name}" (new organization)', root_id)
        return jsonify(_unit_json(_unit_row(conn, root_id), 0, _resolved_logos(conn))), 201

    if user.get('unit_id') is None or not can_access(parent_id):
        return jsonify({'error': 'Forbidden'}), 403
    parent = _unit_row(conn, parent_id)
    if parent is None:
        return jsonify({'error': 'Not found'}), 404
    slug = unique_slug(conn, parent['root_id'], name)
    row = conn.execute(
        'INSERT INTO units (parent_id, root_id, kind, name, slug) VALUES (%s, %s, %s, %s, %s) RETURNING *',
        (parent_id, parent['root_id'], kind, name, slug)).fetchone()
    for k in ('schools', 'locations'):
        conn.execute('INSERT INTO settings (root_id, unit_id, key, value) VALUES (%s, %s, %s, %s)',
                     (parent['root_id'], row['id'], f'tdy_{k}', '[]'))
    g.pop('subtree', None)
    log_action('UNIT_CREATE', f'Created {kind} "{name}" under {parent["name"]}', row['id'])
    # A brand-new unit has no logo of its own but already inherits its parent's.
    return jsonify(_unit_json(row, 0, _resolved_logos(conn))), 201


@app.route('/api/units/<int:unit_id>', methods=['PUT'])
@attached_required
def update_unit(unit_id):
    conn = get_db()
    row = _unit_row(conn, unit_id)
    if row is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(unit_id):
        return jsonify({'error': 'Forbidden'}), 403
    if row['parent_id'] is None and not is_owner(g.current_user):
        return jsonify({'error': 'Only an owner can change the root unit.'}), 403
    data = request.get_json() or {}
    fields, values = [], []
    if 'name' in data:
        name = ' '.join(data['name'].split())[:80] if isinstance(data['name'], str) else ''
        if not name:
            return jsonify({'error': 'Give the unit a name.'}), 400
        fields.append('name = %s'); values.append(name)
    if 'kind' in data:
        if data['kind'] not in UNIT_KINDS:
            return jsonify({'error': f'kind must be one of {", ".join(UNIT_KINDS)}'}), 400
        fields.append('kind = %s'); values.append(data['kind'])
    if not fields:
        return jsonify({'error': 'Nothing to update'}), 400
    values.append(unit_id)
    conn.execute(f'UPDATE units SET {", ".join(fields)} WHERE id = %s', values)
    log_action('UNIT_RENAME', f'{row["name"]} -> {data.get("name", row["name"])} ({data.get("kind", row["kind"])})', unit_id)
    return jsonify(_unit_json(_unit_row(conn, unit_id), None, _resolved_logos(conn)))


@app.route('/api/units/<int:unit_id>', methods=['DELETE'])
@attached_required
def delete_unit(unit_id):
    conn = get_db()
    row = _unit_row(conn, unit_id)
    if row is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(unit_id):
        return jsonify({'error': 'Forbidden'}), 403
    if row['parent_id'] is None and not is_owner(g.current_user):
        return jsonify({'error': 'Only an owner can delete the root unit.'}), 403
    blockers = conn.execute(
        'SELECT (SELECT COUNT(*) FROM units WHERE parent_id = %s) AS children, '
        '(SELECT COUNT(*) FROM personnel WHERE unit_id = %s) AS people, '
        '(SELECT COUNT(*) FROM users WHERE unit_id = %s) AS users',
        (unit_id, unit_id, unit_id)).fetchone()
    if any(blockers.values()):
        return jsonify({'error': 'Move or remove its units, soldiers and users first.', **blockers}), 409
    if conn.execute("SELECT 1 FROM accountability_checks WHERE unit_id = %s AND closed_at = ''",
                    (unit_id,)).fetchone():
        return jsonify({'error': 'Close its full accountability check first.'}), 409
    # A record that someone was reached outlives the unit: its closed checks
    # and any entries still filed under it move up to the parent. (An empty
    # root takes its own with it; there is nobody left to read them.)
    if row['parent_id'] is not None:
        conn.execute('UPDATE accountability_checks SET unit_id = %s WHERE unit_id = %s', (row['parent_id'], unit_id))
        conn.execute('UPDATE accountability_entries SET unit_id = %s WHERE unit_id = %s', (row['parent_id'], unit_id))
    else:
        conn.execute('DELETE FROM accountability_checks WHERE unit_id = %s', (unit_id,))
    conn.execute('DELETE FROM settings WHERE unit_id = %s', (unit_id,))
    # Invites are short-lived credentials, not data (which is why backup skips
    # them); one naming a unit that no longer exists could only ever fail.
    conn.execute('DELETE FROM invites WHERE unit_id = %s', (unit_id,))
    conn.execute('DELETE FROM units WHERE id = %s', (unit_id,))
    g.pop('subtree', None)
    log_action('UNIT_DELETE', f'Deleted {row["kind"]} "{row["name"]}"', row['parent_id'])
    return jsonify({'success': True})


def _logo_writable(conn, unit_id):
    """The guard both writing verbs share.

    Another tenant's id is a 404 (RLS never showed us the row) and so is a
    made-up one: same answer either way, so nothing here says whether a unit
    exists. Inside the tenant but outside your subtree is an ordinary 403.
    """
    if _unit_row(conn, unit_id) is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(unit_id):
        return jsonify({'error': 'Forbidden'}), 403
    return None


@app.route('/api/units/<int:unit_id>/logo', methods=['PUT'])
@attached_required
def set_unit_logo(unit_id):
    conn = get_db()
    denied = _logo_writable(conn, unit_id)
    if denied:
        return denied
    data = request.get_json(silent=True) or {}
    try:
        raw, width, height = _validate_logo_png(data.get('png_base64'))
    except ValueError as exc:
        return jsonify({'error': str(exc)}), 400
    # Store the re-encoded bytes, not the string that arrived: a data: prefix,
    # stray whitespace or non-canonical padding would otherwise change the
    # version hash without changing the image.
    value = base64.b64encode(raw).decode('ascii')
    conn.execute(
        'INSERT INTO settings (root_id, unit_id, key, value) VALUES (%s, %s, %s, %s) '
        'ON CONFLICT (root_id, COALESCE(unit_id, 0), key) DO UPDATE SET value = EXCLUDED.value',
        (_root(), unit_id, LOGO_KEY, value))
    log_action('UNIT_LOGO', f'Logo set ({width}x{height}, {len(raw)} bytes)', unit_id)
    # No logo object here on purpose. The client re-reads /api/units for the
    # new version anyway, and a second implementation of the version hash —
    # in Python, next to the one in SQL — is two things to keep in step and
    # one of them unread.
    return jsonify({'success': True})


@app.route('/api/units/<int:unit_id>/logo', methods=['DELETE'])
@attached_required
def clear_unit_logo(unit_id):
    conn = get_db()
    denied = _logo_writable(conn, unit_id)
    if denied:
        return denied
    removed = conn.execute('DELETE FROM settings WHERE unit_id = %s AND key = %s',
                           (unit_id, LOGO_KEY)).rowcount
    # Idempotent, and only a real removal is audited: the log says what changed.
    if removed:
        log_action('UNIT_LOGO', 'Logo removed', unit_id)
    return jsonify({'success': True})


@app.route('/api/units/<int:unit_id>/logo', methods=['GET'])
@attached_required
def get_unit_logo(unit_id):
    """The PNG of the nearest unit on self -> parent -> ... -> root that has one.

    Deliberately NOT gated on can_access: any attached member of the tenant may
    read any unit's resolved logo, because a team leader's own sidebar shows
    the company's mark and a logo is branding, not data.
    """
    conn = get_db()
    if _unit_row(conn, unit_id) is None:
        return jsonify({'error': 'Not found'}), 404
    resolved = _resolved_logos(conn).get(unit_id)
    row = conn.execute('SELECT value FROM settings WHERE unit_id = %s AND key = %s',
                       (resolved['unit_id'], LOGO_KEY)).fetchone() if resolved else None
    try:
        raw, _, _ = _validate_logo_png(row['value']) if row else (None, 0, 0)
    except ValueError:
        # Stored bytes that would not survive their own validator: say there is
        # no logo rather than hand a browser something nobody vouched for.
        app.logger.warning('unit %s holds an unreadable logo', resolved['unit_id'])
        raw = None
    if raw is None:
        return jsonify({'error': 'Not found'}), 404
    return Response(raw, mimetype='image/png', headers={
        # The client cache-busts with ?v=<hash>, so the bytes at a given URL
        # genuinely never change. Private: it is one tenant's mark.
        'Cache-Control': 'private, max-age=31536000, immutable',
        'X-Content-Type-Options': 'nosniff',
    })


# ── Personnel routes ──

@app.route('/api/personnel', methods=['GET'])
@attached_required
def get_personnel():
    scope = _unit_scope(request.args.get('unit'))
    if scope is None:
        return jsonify({'error': 'Forbidden'}), 403
    unit_id, ids = scope
    conn = get_db()
    _reconcile_absences(conn, app_today())
    rows = conn.execute(
        'SELECT * FROM personnel WHERE unit_id = ANY(%s) ORDER BY rank, last, first', (list(ids),)
    ).fetchall()
    scheduled_rows = conn.execute(
        "SELECT * FROM scheduled_events WHERE unit_id = ANY(%s) AND state != 'completed' "
        'ORDER BY from_date, to_date, id', (list(ids),)
    ).fetchall()
    scheduled_by_person = {}
    for r in scheduled_rows:
        scheduled_by_person.setdefault(r['person_id'], []).append(dict(r))
    result = []
    for r in rows:
        item = dict(r)
        item['scheduled_events'] = scheduled_by_person.get(r['id'], [])
        result.append(item)
    return jsonify(result)


@app.route('/api/personnel', methods=['POST'])
@attached_required
def add_person():
    data = request.get_json() or {}
    unit_id = data.get('unit_id')
    if not can_access(unit_id):
        return jsonify({'error': 'Forbidden'}), 403
    err = _name_errors(data) or _no_formation_error(data)
    if err:
        return jsonify(err), 400
    conn = get_db()
    cur = conn.execute(
        'INSERT INTO personnel (rank, last, first, no_formation, unit_id, root_id) '
        'VALUES (%s, %s, %s, %s, %s, %s) RETURNING id',
        (data.get('rank', '').strip(), data.get('last', '').strip(), data.get('first', '').strip(),
         data.get('no_formation', False), int(unit_id), _root())
    )
    new_id = cur.fetchone()['id']
    row = conn.execute('SELECT * FROM personnel WHERE id = %s', (new_id,)).fetchone()
    log_action('ADD_PERSON', f'{data.get("rank","")} {data.get("last","")}, {data.get("first","")}', int(unit_id))
    return jsonify(dict(row)), 201


# What a leader's screen showed when they marked somebody present: see
# _ends_unseen_absence().
SEEN_KEYS = ('seen_status', 'seen_from_date', 'seen_to_date')


def _ends_unseen_absence(conn, person_id, data):
    """The error for a present mark that would end an absence its sender was
    not looking at, or None.

    Marking somebody present ends whatever absence is running, and that cannot
    be undone. A screen opened before another leader booked two weeks of leave
    still shows "unaccounted" or "late", so the client says which status it
    was showing (seen_status, with its dates for an absence) and this compares
    it with the roster under the person's row lock. A request without
    seen_status, from a client older than this, is not checked.
    """
    if 'seen_status' not in data:
        return None
    now = conn.execute('SELECT rank, last, first, status, from_date, to_date FROM personnel WHERE id = %s',
                       (person_id,)).fetchone()
    if now['status'] not in ABSENCE_STATUSES:
        return None
    seen = tuple(data.get(k) or '' for k in SEEN_KEYS)
    if seen == (now['status'], now['from_date'] or '', now['to_date'] or ''):
        return None
    return {'error': f'{_who(now)} is now on the roster as {_absence_label(now)}. '
                     'Nothing was changed. Check their status, then try again.',
            'code': 'absence_changed'}


@app.route('/api/personnel/<int:person_id>', methods=['PUT'])
@attached_required
def update_person(person_id):
    data = request.get_json() or {}
    err = _name_errors(data) or _no_formation_error(data)
    if err:
        return jsonify(err), 400
    for col in ('status', 'notes', 'from_date', 'to_date', 'present_date', *SEEN_KEYS):
        if col in data and not isinstance(data[col], str):
            return jsonify({'error': f'{col} must be text.', 'field': col}), 400
    if 'only_if_unaccounted' in data and not isinstance(data['only_if_unaccounted'], bool):
        return jsonify({'error': 'only_if_unaccounted must be true or false.'}), 400
    if data.get('only_if_unaccounted') and (
            data.get('status') != 'present' or data.get('present_date') != app_today()):
        return jsonify({'error': 'A guarded present mark must be for today.'}), 400
    conn = get_db()
    # All absence writers take this lock before touching scheduled_events.
    # A bulk-present request from a stale tab must inspect committed server
    # truth after an in-flight booking, rather than end that new absence.
    person = _person_or_none(conn, person_id, for_update=True)
    if person is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(person['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    # Decide from committed truth, not from a cache no roster read has
    # reconciled yet today: an absence that ended yesterday must not be "cut
    # short" (its to_date rewritten forward, ABSENCE_ENDED_EARLY audited), and
    # one that starts today must be seen. _sync_person_status() only ever
    # overwrites a cached absence or a fresh activation, so a hand-set present
    # is left alone here exactly as on a roster read.
    cached = person['status']
    _sync_person_status(conn, person_id, app_today())
    person = _person_or_none(conn, person_id)
    if data.get('status') == 'present' and cached == 'present' and person['status'] != 'present' \
            and not data.get('only_if_unaccounted'):
        # The absence activated just now, so this tab's 'present' is the
        # status apiUpdate() resends, read before it began — not a decision to
        # end an absence its sender never saw. Treat it as that resend (a
        # no-op on status); the reply carries the absence back to the client.
        data = dict(data, status=person['status'])
        # Nor is it a mark: stamping present_date on a soldier who is away
        # would count them accounted for the day the absence ends.
        data.pop('present_date', None)
    if data.get('only_if_unaccounted'):
        reason = ('away' if person['status'] != 'present' else
                  'already_accounted' if person['present_date'] == app_today() else None)
        if reason:
            row = conn.execute('SELECT * FROM personnel WHERE id = %s', (person_id,)).fetchone()
            return jsonify({**dict(row), 'skipped': True, 'skip_reason': reason})
    if data.get('status') == 'present' and person['status'] != 'present':
        err = _ends_unseen_absence(conn, person_id, data)
        if err:
            return jsonify(err), 409
    # This route only ever marks a soldier present. apiUpdate() resends the
    # current status on every save, so that one is a no-op; anything else is
    # an absence, and an absence is a scheduled_events row, not a string here.
    status = data.get('status', person['status'])
    if status not in ('present', person['status']):
        return jsonify({'error': 'Book an absence with POST /api/personnel/<id>/schedule; '
                                 'this route only marks a soldier present.', 'field': 'status'}), 400
    updates = {c: data[c] for c in ('rank', 'last', 'first', 'present_date', 'no_formation') if c in data}
    # status/from_date/to_date/notes are _sync_person_status()'s display cache
    # while an absence is current, so the body only writes them for a soldier
    # who is, or is becoming, present.
    if status == 'present':
        if person['status'] != 'present':
            updates.update(status='present', from_date='', to_date='', notes='')
        if 'notes' in data:
            updates['notes'] = data['notes']
    fields = [f'{col} = %s' for col in updates]
    values = list(updates.values())
    moved_to = None
    if 'unit_id' in data:
        # can_access() before int(): it already answers False for anything that
        # is not a unit id the caller may see, so junk in the body is a 403
        # rather than a 500 on the cast.
        if not can_access(data['unit_id']):
            return jsonify({'error': 'Forbidden'}), 403
        if int(data['unit_id']) != person['unit_id']:
            moved_to = int(data['unit_id'])
            fields.append('unit_id = %s'); values.append(moved_to)
    if not fields and 'status' not in data:
        return jsonify({'error': 'No fields to update'}), 400
    if fields:
        values.append(person_id)
        conn.execute(f'UPDATE personnel SET {", ".join(fields)} WHERE id = %s', values)
    if moved_to is not None:
        # Child rows follow the soldier so the subtree view and RLS cache stay true.
        conn.execute('UPDATE scheduled_events SET unit_id = %s WHERE person_id = %s', (moved_to, person_id))
        conn.execute('UPDATE duty_roster SET unit_id = %s WHERE person_id = %s', (moved_to, person_id))
        log_action('PERSON_MOVE', f'{_display_name(person)}: unit {person["unit_id"]} -> {moved_to}', moved_to)
    # Only the transition matters: apiUpdate() resends the current status on
    # every save, so a TDY soldier being marked present-for-today still PUTs
    # status='tdy' and must not have their absence closed.
    if status == 'present' and person['status'] in ABSENCE_STATUSES:
        _end_running_absence(conn, person_id, app_today())
    row = conn.execute('SELECT * FROM personnel WHERE id = %s', (person_id,)).fetchone()
    if status != person['status']:
        log_action('UPDATE_STATUS', f'{_display_name(person)}: {person["status"]} -> {status}', person['unit_id'])
    return jsonify(dict(row))


def _no_formation_error(data):
    if 'no_formation' in data and not isinstance(data['no_formation'], bool):
        return {'error': 'no_formation must be true or false.', 'field': 'no_formation'}
    return None


def _name_errors(data):
    """A soldier's own name, checked on create and on edit.

    Both routes take the same three columns off the same modal, so the check
    belongs in one place rather than in whichever route somebody remembered.
    A name is required here, unlike a profile field, because a roster row with
    no name is not a person anybody can account for.
    """
    for col in ('rank', 'last', 'first'):
        if col in data and not isinstance(data[col], str):
            return {'error': 'Rank and name must be text.', 'field': col}
    for col in ('last', 'first'):
        if col not in data:
            continue
        value = (data.get(col) or '').strip()
        if not value:
            return {'error': 'First and last name are required.', 'field': col}
        msg = validation.validate_field(col, value)
        if msg:
            return {'error': msg, 'field': col}
    return None


PROFILE_FIELDS = (
    'phone', 'email', 'address', 'emergency_name', 'emergency_phone',
    'address_street', 'address_street2', 'address_city', 'address_state', 'address_zip',
    'spouse_dependents', 'next_of_kin', 'dod_id', 'date_of_rank', 'mos',
    'clearance', 'ets_date', 'section', 'profile_notes',
    'flags', 'medical_date', 'dental_date', 'weapons_qual', 'dob',
)


# ── Alpha-roster import ──
# POST /api/personnel/import takes rows the client has already split out of a
# CSV/TSV and mapped to columns. The server is the one place that decides what
# a row means — rank spelling, which unit, duplicate or not — so the preview
# is the same code with dry_run on, and cannot promise something the real
# import then refuses.

# Same order as RANK_ORDER in index.html.
RANKS = ('COL', 'LTC', 'MAJ', 'CPT', '1LT', '2LT',
         'CW5', 'CW4', 'CW3', 'CW2', 'WO1',
         'CSM', 'SGM', '1SG', 'MSG', 'SFC', 'SSG', 'SGT', 'CPL',
         'SPC', 'PFC', 'PV2', 'PVT')
# Keys are what normalize_rank() leaves after upper-casing and dropping
# spaces, dots and hyphens ("Sp-4" -> "SP4"). Only spellings with one meaning:
# a bare "LT" could be either lieutenant, so it stays an error.
RANK_ALIASES = {
    'PV1': 'PVT', 'PRIVATE': 'PVT', 'SP4': 'SPC', 'SPEC': 'SPC', 'SPECIALIST': 'SPC',
    '1STLT': '1LT', '2NDLT': '2LT', 'FIRSTLT': '1LT', 'SECONDLT': '2LT',
    '1STSGT': '1SG', 'FIRSTSGT': '1SG', '1STSG': '1SG',
    'SERGEANT': 'SGT', 'CORPORAL': 'CPL', 'CAPTAIN': 'CPT', 'MAJOR': 'MAJ', 'COLONEL': 'COL',
    'CWO2': 'CW2', 'CWO3': 'CW3', 'CWO4': 'CW4', 'CWO5': 'CW5', 'W01': 'WO1',
}
IMPORT_MAX_ROWS = 500
# The profile columns an alpha roster plausibly carries. Not weapons_qual (JSON),
# flags or the legacy free-text address; those are entered on the soldier page.
IMPORT_PROFILE_FIELDS = (
    'phone', 'email', 'dod_id', 'dob', 'mos', 'section', 'clearance', 'date_of_rank', 'ets_date',
    'emergency_name', 'emergency_phone', 'next_of_kin', 'spouse_dependents',
    'address_street', 'address_street2', 'address_city', 'address_state', 'address_zip',
    'medical_date', 'dental_date',
)


def normalize_rank(raw):
    """A rank off a spreadsheet as the app spells it, or None."""
    key = re.sub(r'[\s.\-]', '', raw if isinstance(raw, str) else '').upper()
    key = RANK_ALIASES.get(key, key)
    return key if key in RANKS else None


def _unit_gate(conn, raw):
    """(unit_id, None), or (None, response): 404 for a unit RLS does not hand
    over (another tenant's, or none at all), 403 for one in this tenant but
    outside the caller's subtree."""
    try:
        unit_id = int(raw)
    except (TypeError, ValueError):
        return None, (jsonify({'error': 'unit_id is required.'}), 400)
    if _unit_row(conn, unit_id) is None:
        return None, (jsonify({'error': 'Not found'}), 404)
    if not can_access(unit_id):
        return None, (jsonify({'error': 'Forbidden'}), 403)
    return unit_id, None


def _name_key(last, first):
    """Rank-agnostic identity for duplicate detection."""
    return (' '.join(last.lower().split()), ' '.join(first.lower().split()))


def _import_row(r, default_unit, unit_by_label, unit_name, seen, include_dups):
    """One row's verdict. Mutates `seen` when the row will be added, so a
    repeat further down the same file reads as a duplicate of it."""
    if not isinstance(r, dict) or any(v is not None and not isinstance(v, str) for v in r.values()):
        return {'error': 'Every cell must be text.', 'action': 'error'}
    raw_rank = (r.get('rank') or '').strip()
    last, first = (r.get('last') or '').strip(), (r.get('first') or '').strip()
    rank = normalize_rank(raw_rank)
    error = None
    if rank is None:
        error = f'Unknown rank "{raw_rank}".' if raw_rank else 'Rank is missing.'
    else:
        bad = _name_errors({'last': last, 'first': first})
        error = bad and bad['error']
    label = (r.get('unit') or '').strip()
    matches = unit_by_label.get(label.lower(), set()) if label else set()
    target = next(iter(matches)) if len(matches) == 1 else default_unit
    profile = {f: r[f].strip() for f in IMPORT_PROFILE_FIELDS if (r.get(f) or '').strip()}
    if not error:
        errors = validation.validate_profile(profile)
        if errors:
            error = f'{errors[0][0]}: {errors[0][1]}'
    key = _name_key(last, first)
    duplicate = key in seen
    action = 'error' if error else ('duplicate' if duplicate and not include_dups else 'add')
    if action == 'add':
        seen.add(key)
    return {'rank': rank or raw_rank, 'last': last, 'first': first, 'unit_id': target,
            'unit_name': unit_name.get(target, ''), 'unit_label': label,
            'unit_matched': not label or len(matches) == 1, 'unit_ambiguous': len(matches) > 1,
            'duplicate': duplicate, 'profile': profile, 'error': error, 'action': action}


@app.route('/api/personnel/import', methods=['POST'])
@attached_required
def import_personnel():
    data = request.get_json(silent=True) or {}
    conn = get_db()
    default_unit, err = _unit_gate(conn, data.get('unit_id'))
    if err:
        return err
    rows = data.get('rows')
    if not isinstance(rows, list) or not rows:
        return jsonify({'error': 'Nothing to import.'}), 400
    if len(rows) > IMPORT_MAX_ROWS:
        return jsonify({'error': f'Import {IMPORT_MAX_ROWS} rows or fewer at a time.'}), 400
    include_dups = data.get('include_duplicates') is True

    # Units are matched only inside the caller's subtree, so a row can never
    # name its way past can_access; an unmatched or ambiguous label falls back
    # to the unit the import was started from and says so.
    subtree = list(current_subtree())
    units = conn.execute('SELECT id, name, slug FROM units WHERE id = ANY(%s)', (subtree,)).fetchall()
    unit_by_label, unit_name = {}, {}
    for u in units:
        unit_name[u['id']] = u['name']
        for label in {u['name'].strip().lower(), u['slug'].lower()}:
            unit_by_label.setdefault(label, set()).add(u['id'])
    seen = {_name_key(p['last'] or '', p['first'] or '') for p in conn.execute(
        'SELECT last, first FROM personnel WHERE unit_id = ANY(%s)', (subtree,)).fetchall()}

    out = []
    for i, r in enumerate(rows):
        verdict = _import_row(r, default_unit, unit_by_label, unit_name, seen, include_dups)
        verdict['index'] = i
        out.append(verdict)
    counts = {k: sum(1 for v in out if v['action'] == k) for k in ('add', 'duplicate', 'error')}
    if data.get('dry_run') is True:
        return jsonify({'rows': out, 'counts': counts})
    if counts['error']:
        return jsonify({'error': f'{counts["error"]} row(s) have errors; fix or leave them out first.',
                        'rows': out, 'counts': counts}), 400

    # One request is one transaction: a failure part-way leaves nothing behind.
    added = []
    for v in out:
        if v['action'] != 'add':
            continue
        person_id = conn.execute(
            'INSERT INTO personnel (rank, last, first, unit_id, root_id) VALUES (%s, %s, %s, %s, %s) RETURNING id',
            (v['rank'], v['last'], v['first'], v['unit_id'], _root())).fetchone()['id']
        if v['profile']:
            cols = ['person_id', 'root_id', *v['profile']]
            conn.execute(f'INSERT INTO personnel_profile ({", ".join(cols)}) '
                         f'VALUES ({", ".join(["%s"] * len(cols))})',
                         (person_id, _root(), *v['profile'].values()))
        added.append(person_id)
    log_action('IMPORT_PERSONNEL', f'{len(added)} added, {counts["duplicate"]} duplicates skipped', default_unit)
    people = conn.execute('SELECT * FROM personnel WHERE id = ANY(%s) ORDER BY id', (added,)).fetchall()
    return jsonify({'added': len(added), 'skipped_duplicates': counts['duplicate'],
                    'people': [dict(p) for p in people]}), 201


@app.route('/api/personnel/<int:person_id>/profile', methods=['GET'])
@attached_required
def get_profile(person_id):
    conn = get_db()
    person = _person_or_none(conn, person_id)
    if person is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(person['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    row = conn.execute('SELECT * FROM personnel_profile WHERE person_id = %s', (person_id,)).fetchone()
    profile = dict(row) if row else {'person_id': person_id, **{f: '' for f in PROFILE_FIELDS}}
    return jsonify(profile)


@app.route('/api/personnel/<int:person_id>/profile', methods=['PUT'])
@attached_required
def update_profile(person_id):
    data = request.get_json() or {}
    conn = get_db()
    person = _person_or_none(conn, person_id)
    if person is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(person['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403

    updates = {f: data[f] for f in PROFILE_FIELDS if f in data}
    if not updates:
        return jsonify({'error': 'No fields to update'}), 400

    # The client checks the same rules and will not normally send anything
    # that fails them, but the client is not the boundary — curl is. This
    # normalizes in place (one phone spelling, upper-case MOS) and then
    # refuses the whole write rather than storing part of it.
    errors = validation.validate_profile(updates)
    if errors:
        field, message = errors[0]
        return jsonify({'error': message, 'field': field}), 400

    # Ensure a row exists, then update only the provided columns. The tenant
    # comes from the soldier, never from the request.
    conn.execute(
        'INSERT INTO personnel_profile (person_id, root_id) VALUES (%s, %s) ON CONFLICT (person_id) DO NOTHING',
        (person_id, person['root_id'])
    )
    assignments = ', '.join(f'{col} = %s' for col in updates)
    conn.execute(
        f'UPDATE personnel_profile SET {assignments} WHERE person_id = %s',
        [*updates.values(), person_id]
    )
    row = conn.execute('SELECT * FROM personnel_profile WHERE person_id = %s', (person_id,)).fetchone()
    log_action('UPDATE_PROFILE', f'{_display_name(person)}', person['unit_id'])
    return jsonify(dict(row))


def _absence_window(data, status, today):
    """(from_date, to_date, error) off a schedule body.

    Both are canonical YYYY-MM-DD or empty; everything that compares them
    (_derive_state, availability) compares strings, so '20261001' or
    'tomorrow' would sort into the wrong place rather than fail. A blank start
    means today. late/excused are same-day states, so a blank end means today
    too rather than "until further notice".
    """
    raw = {}
    for col in ('from_date', 'to_date'):
        value = data.get(col) or ''
        if not isinstance(value, str):
            return None, None, f'{col} must be a date.'
        value = value.strip()
        if value:
            try:
                ok = date.fromisoformat(value).isoformat() == value
            except ValueError:
                ok = False
            if not ok:
                return None, None, f'{col} must be a date (YYYY-MM-DD).'
        raw[col] = value
    from_date = raw['from_date'] or today
    to_date = raw['to_date']
    if not to_date and status in ('late', 'excused'):
        to_date = from_date
    if to_date and to_date < from_date:
        return None, None, 'The absence ends before it starts.'
    return from_date, to_date, None


def _filed_at_once(conn, person_id, from_date, to_date, today, event_id=None):
    """The error for a window that would become history the moment it is saved,
    or None.

    Only one absence is current: _sync_person_status() keeps the one that
    starts last (then the highest id) and files the others as completed. So an
    absence that covers today but starts before the one already running would
    be saved, answered with a success, and never appear on the roster. The
    caller holds the person's row lock. event_id is the row being edited; a new
    booking gets the highest id.
    """
    if _derive_state({'from_date': from_date, 'to_date': to_date}, today) != 'active':
        return None
    live = conn.execute(
        "SELECT * FROM scheduled_events WHERE person_id = %s AND state != 'completed' "
        'ORDER BY from_date DESC, id DESC', (person_id,)).fetchall()
    running = next((r for r in live if r['id'] != event_id and _derive_state(r, today) == 'active'), None)
    if running is None or (from_date, event_id or float('inf')) > (running['from_date'] or '', running['id']):
        return None
    who = conn.execute('SELECT rank, last, first FROM personnel WHERE id = %s', (person_id,)).fetchone()
    return {'error': f'{_who(who)} already has {_absence_label(running)}, which starts later than this. '
                     'This one would go straight to their history. '
                     'Edit or end that one first, or choose a later start.',
            'code': 'starts_before_current'}


@app.route('/api/personnel/<int:person_id>/schedule', methods=['POST'])
@attached_required
def add_scheduled_event(person_id):
    data = request.get_json() or {}
    conn = get_db()
    person = _person_or_none(conn, person_id, for_update=True)
    if person is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(person['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403

    status = data['status'].strip() if isinstance(data.get('status'), str) else ''
    if status not in ABSENCE_STATUSES:
        return jsonify({'error': 'Invalid scheduled status'}), 400

    from_date, to_date, err = _absence_window(data, status, app_today())
    if err:
        return jsonify({'error': err}), 400
    if data.get('recurrence'):
        return _add_absence_series(conn, person, status, from_date, to_date, data)
    err = _filed_at_once(conn, person_id, from_date, to_date, app_today())
    if err:
        return jsonify(err), 409

    # created_at comes from app_stamp(), not the column DEFAULT: the DEFAULT's
    # now() runs in the db container, whose timezone is UTC, which would stamp
    # a 2130 absence with tomorrow's date. See the Time section of CLAUDE.md.
    #
    # A double-tapped Save used to insert a second identical row — four of
    # them once. The same person, status and window is never a real second
    # absence, so the partial unique index scheduled_events_live_dedupe
    # refuses it (two racing requests included) and the caller gets the live
    # row that exists. A completed one does not count: that absence is over.
    cur = conn.execute(
        'INSERT INTO scheduled_events (person_id, unit_id, root_id, status, from_date, to_date, notes, location, state, created_at) '
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'scheduled', %s) "
        "ON CONFLICT (person_id, status, from_date, to_date) WHERE state != 'completed' "
        'DO NOTHING RETURNING id',
        (person_id, person['unit_id'], person['root_id'], status, from_date, to_date,
         data.get('notes', ''), data.get('location', ''), app_stamp())
    )
    inserted = cur.fetchone()
    if inserted is None:
        dup = conn.execute(
            'SELECT * FROM scheduled_events WHERE person_id = %s AND status = %s '
            "AND from_date = %s AND to_date = %s AND state != 'completed'",
            (person_id, status, from_date, to_date)
        ).fetchone()
        return jsonify(dict(dup)), 200
    new_id = inserted['id']
    _sync_person_status(conn, person_id, app_today())
    row = conn.execute('SELECT * FROM scheduled_events WHERE id = %s', (new_id,)).fetchone()
    log_action('SCHEDULE_STATUS', f'{person["rank"]} {person["last"]}: {status} on {data.get("from_date", "")}', person['unit_id'])
    return jsonify(dict(row)), 201


# ── Repeating absences ──
# Expanded into individual scheduled_events rows when booked, so every
# occurrence is an ordinary absence: the lifecycle, availability, duty
# conflicts and the soldier's history need no idea that repeats exist.
RECURRENCE_MAX_OCCURRENCES = 60
RECURRENCE_MAX_DAYS = 183
SERIES_ID_RE = re.compile(r'[0-9a-f]{32}')


def expand_recurrence(rec, from_date, to_date, today):
    """([(from, to), ...], error) for a recurrence rule. Pure.

    rec is {'type': 'weekly', 'weekdays': [0..6, Monday = 0], 'until'} or
    {'type': 'interval', 'every': N, 'until'}. Each occurrence keeps the first
    window's length; `until` is the last day an occurrence may START on.
    """
    if not isinstance(rec, dict):
        return None, 'recurrence must be an object.'
    if not to_date:
        return None, 'A repeating absence needs an end date.'
    until_raw = rec.get('until')
    try:
        until = date.fromisoformat(until_raw)
        if until.isoformat() != until_raw:
            raise ValueError
    except (TypeError, ValueError):
        return None, 'Choose the date the repeats stop (YYYY-MM-DD).'
    start, end = date.fromisoformat(from_date), date.fromisoformat(to_date)
    if until < start:
        return None, 'The repeats stop before the absence starts.'
    if until > date.fromisoformat(today) + timedelta(days=RECURRENCE_MAX_DAYS):
        return None, f'Repeats can run at most {RECURRENCE_MAX_DAYS} days ahead.'
    length = end - start
    kind = rec.get('type')
    if kind == 'weekly':
        days = rec.get('weekdays')
        if not isinstance(days, list) or not days or \
                not all(isinstance(d, int) and not isinstance(d, bool) and 0 <= d <= 6 for d in days):
            return None, 'Pick at least one weekday.'
        starts = [start + timedelta(days=i) for i in range((until - start).days + 1)
                  if (start + timedelta(days=i)).weekday() in days]
    elif kind == 'interval':
        every = rec.get('every')
        if not isinstance(every, int) or isinstance(every, bool) or not 1 <= every <= RECURRENCE_MAX_DAYS:
            return None, f'Repeat every 1 to {RECURRENCE_MAX_DAYS} days.'
        starts = [start + timedelta(days=i) for i in range(0, (until - start).days + 1, every)]
    else:
        return None, 'recurrence type must be weekly or interval.'
    if not starts:
        return None, 'No dates match that pattern.'
    if len(starts) > RECURRENCE_MAX_OCCURRENCES:
        return None, f'That makes {len(starts)} absences; {RECURRENCE_MAX_OCCURRENCES} is the most one booking can make.'
    # One soldier can only be on one absence at a time; overlapping repeats
    # would file all but one as history the day they begin.
    if any(b <= a + length for a, b in zip(starts, starts[1:])):
        return None, 'Each repeat has to end before the next one begins.'
    return [(s.isoformat(), (s + length).isoformat()) for s in starts], None


def _add_absence_series(conn, person, status, from_date, to_date, data):
    windows, err = expand_recurrence(data.get('recurrence'), from_date, to_date, app_today())
    if err:
        return jsonify({'error': err}), 400
    # Occurrences never overlap, so at most one covers today.
    for f, t in windows:
        err = _filed_at_once(conn, person['id'], f, t, app_today())
        if err:
            return jsonify(err), 409
    series_id = secrets.token_hex(16)
    created = []
    # Same double-tap guard as a single booking, row by row: a repeat of this
    # request finds every window already live and creates nothing.
    for f, t in windows:
        row = conn.execute(
            'INSERT INTO scheduled_events (person_id, unit_id, root_id, status, from_date, to_date, notes, location, '
            'state, created_at, series_id) '
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'scheduled', %s, %s) "
            "ON CONFLICT (person_id, status, from_date, to_date) WHERE state != 'completed' "
            'DO NOTHING RETURNING id',
            (person['id'], person['unit_id'], person['root_id'], status, f, t,
             data.get('notes', ''), data.get('location', ''), app_stamp(), series_id)).fetchone()
        if row:
            created.append(row['id'])
    if not created:
        return jsonify({'series_id': None, 'created': 0, 'skipped': len(windows)}), 200
    _sync_person_status(conn, person['id'], app_today())
    log_action('SCHEDULE_SERIES', f'{person["rank"]} {person["last"]}: {status} x{len(created)} '
                                  f'{windows[0][0]} - {windows[-1][1]}', person['unit_id'])
    return jsonify({'series_id': series_id, 'created': len(created),
                    'skipped': len(windows) - len(created)}), 201


@app.route('/api/schedules/series/<series_id>', methods=['DELETE'])
@attached_required
def delete_absence_series(series_id):
    """Cancel what is left of a repeating absence: the occurrences that have
    not started. A running one and the history stay; they are single rows."""
    if not SERIES_ID_RE.fullmatch(series_id):
        return jsonify({'error': 'Not found'}), 404
    conn = get_db()
    row = conn.execute('SELECT person_id, unit_id FROM scheduled_events WHERE series_id = %s LIMIT 1',
                       (series_id,)).fetchone()
    if row is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(row['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    today = app_today()
    # States first, so an occurrence that began today is running, not "remaining".
    _sync_person_status(conn, row['person_id'], today)
    n = conn.execute("DELETE FROM scheduled_events WHERE series_id = %s AND state = 'scheduled'",
                     (series_id,)).rowcount
    _sync_person_status(conn, row['person_id'], today)
    log_action('DELETE_SERIES', f'person {row["person_id"]}: {n} remaining occurrence(s) removed', row['unit_id'])
    return jsonify({'deleted': n})


@app.route('/api/directory', methods=['GET'])
@attached_required
def get_directory():
    scope = _unit_scope(request.args.get('unit'))
    if scope is None:
        return jsonify({'error': 'Forbidden'}), 403
    unit_id, ids = scope
    conn = get_db()
    _reconcile_absences(conn, app_today())
    # unit_id rides along so a company-level directory can label which platoon
    # each soldier is in; a single-unit view simply ignores it.
    rows = conn.execute(
        'SELECT p.id, p.rank, p.last, p.first, p.status, p.present_date, p.from_date, p.to_date, p.notes, p.unit_id, '
        '       pp.dod_id, pp.dob, pp.mos, pp.section, pp.phone '
        'FROM personnel p LEFT JOIN personnel_profile pp ON pp.person_id = p.id '
        'WHERE p.unit_id = ANY(%s) ORDER BY p.rank, p.last, p.first', (list(ids),)
    ).fetchall()
    upcoming = conn.execute(
        "SELECT person_id, status, from_date, to_date FROM scheduled_events "
        "WHERE unit_id = ANY(%s) AND state = 'scheduled' ORDER BY from_date, id", (list(ids),)
    ).fetchall()
    next_by_person = {}
    for e in upcoming:
        next_by_person.setdefault(e['person_id'], dict(e))
    result = []
    for r in rows:
        item = dict(r)
        item['next_absence'] = next_by_person.get(r['id'])
        result.append(item)
    return jsonify(result)


# A planning question, not a logbook question: a year is plenty and it keeps
# the day-by-day loop below bounded whatever arrives in the query string.
MAX_AVAILABILITY_DAYS = 366


# The one exception to "the dates decide": a row already completed with
# to_date = today. _derive_state() only completes a row the day *after* its
# to_date, so this is a same-day absence ended by marking the soldier present
# (_end_running_absence) — or an overlap loser whose winner still covers today.
# Either way it must not make a soldier who is standing here unavailable.
ENDED_TODAY_EXCLUSION = "NOT (state = 'completed' AND to_date = %s)"


def _display_name(p):
    """'SGT Last, First', or 'SGT Last' when no first name is on file (a roster
    imported as surnames only) — never a dangling comma. index.html's
    lastFirst() is the same rule."""
    last, first = (p['last'] or '').strip(), (p['first'] or '').strip()
    return f"{(p['rank'] or '').strip()} {last}{', ' + first if first else ''}".strip()


def _absence_covers(row, day_str):
    """Does this absence window cover `day_str`?

    Same open-ended semantics as _derive_state(): an empty from_date means
    "already started", an empty to_date means "open-ended".
    """
    if row['from_date'] and row['from_date'] > day_str:
        return False
    if row['to_date'] and row['to_date'] < day_str:
        return False
    return True


def _covered_days(row, start_str, end_str):
    """Which days of [start, end] this absence covers, as ISO strings."""
    day, end = date.fromisoformat(start_str), date.fromisoformat(end_str)
    days = []
    while day <= end:
        iso = day.isoformat()
        if _absence_covers(row, iso):
            days.append(iso)
        day += timedelta(days=1)
    return days


@app.route('/api/availability', methods=['GET'])
@attached_required
def get_availability():
    """Who is free on a date (or across a range), and who is not, and why.

    Derived from scheduled_events, never from personnel.status: that column is
    only a display cache of *today*, so it cannot answer a question about next
    Tuesday.

    The rule on state: the dates decide, whatever the state says. 'completed'
    is a statement about today — _derive_state() completes a row the day after
    its to_date — so it is not evidence about the day being asked about. A row
    can be completed while its to_date is still in the future in exactly two
    ways: _sync_person_status() files a losing overlapping window as history,
    and a v1 backup restores everything unreconciled. In both the window itself
    was never cancelled, so the soldier really is spoken for and calling them
    available is the dangerous error. A soldier who genuinely came back early
    has their to_date rewritten to yesterday by _end_running_absence(), so that
    row can never cover a future day and drops out on the dates alone. One rule
    covers all of it, and nothing silently vanishes.
    """
    scope = _unit_scope(request.args.get('unit'))
    if scope is None:
        return jsonify({'error': 'Forbidden'}), 403
    unit_id, ids = scope

    # Canonical only, the rotation route's rule: Python's fromisoformat also
    # takes '20261001', which then compares against stored dates as a string
    # and sorts into the wrong place.
    start = _iso_day((request.args.get('date') or '').strip() or app_today())
    end = _iso_day((request.args.get('to') or '').strip() or start or '')
    if not start or not end:
        return jsonify({'error': 'Dates must be YYYY-MM-DD'}), 400
    span = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1
    if span < 1:
        return jsonify({'error': 'The end of the range is before the start'}), 400
    if span > MAX_AVAILABILITY_DAYS:
        return jsonify({'error': f'Ask about {MAX_AVAILABILITY_DAYS} days or fewer'}), 400

    conn = get_db()
    people = conn.execute(
        'SELECT id, rank, last, first, status, unit_id FROM personnel WHERE unit_id = ANY(%s) '
        'ORDER BY rank, last, first', (list(ids),)
    ).fetchall()
    # Windows that overlap the question at all; _covered_days works out which
    # days exactly. Open bounds are stored as '' and must not be compared.
    events = conn.execute(
        'SELECT * FROM scheduled_events WHERE unit_id = ANY(%s) '
        "AND (from_date = '' OR from_date <= %s) AND (to_date = '' OR to_date >= %s) "
        f'AND {ENDED_TODAY_EXCLUSION} ORDER BY from_date, id', (list(ids), end, start, app_today())
    ).fetchall()

    by_person = {}
    for e in events:
        by_person.setdefault(e['person_id'], []).append(e)

    available, unavailable = [], []
    for p in people:
        who = {'id': p['id'], 'rank': p['rank'], 'last': p['last'], 'first': p['first'], 'unit_id': p['unit_id']}
        covering = []
        for e in by_person.get(p['id'], []):
            hit = _covered_days(e, start, end)
            if hit:
                covering.append((e, hit))
        if not covering:
            available.append(who)
            continue
        # The newest window supplies the reason — the same tie-break
        # _sync_person_status() uses to pick the one current absence.
        primary = covering[-1][0]
        days = sorted({d for _, hit in covering for d in hit})
        unavailable.append({
            **who,
            'status': primary['status'],
            'from_date': primary['from_date'],
            'to_date': primary['to_date'],
            'notes': primary['notes'] or '',
            'location': primary['location'] or '',
            'days': days,
            'whole_range': len(days) == span,
        })

    return jsonify({
        'unit': unit_id, 'date': start, 'to': end, 'span': span,
        'available': available, 'unavailable': unavailable,
    })


@app.route('/api/personnel/<int:person_id>/absences', methods=['GET'])
@attached_required
def get_absences(person_id):
    conn = get_db()
    person = _person_or_none(conn, person_id)
    if person is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(person['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    _reconcile_absences(conn, app_today())
    rows = conn.execute(
        'SELECT * FROM scheduled_events WHERE person_id = %s ORDER BY from_date DESC, id DESC',
        (person_id,)
    ).fetchall()
    return jsonify({'absences': [dict(r) for r in rows]})


# ── Quick add ──
# A sentence ("Boundy is going to Fort Bliss for 2 weeks starting Jan 1 for
# live aircraft") read by Claude into proposed absences. Writes nothing: the
# client opens each proposal in the ordinary absence modal and the leader
# saves it through POST .../schedule. Off unless ANTHROPIC_API_KEY is set, and
# only for the organizations in QUICK_ADD_ROOTS, because the operator pays
# for every call. The rule itself is quick_add.py.
ANTHROPIC_API_KEY = os.environ.get('ANTHROPIC_API_KEY', '').strip()
ANTHROPIC_URL = 'https://api.anthropic.com/v1/messages'
ANTHROPIC_TIMEOUT = 20      # under gunicorn's 30 s worker timeout
QUICK_ADD_ROOTS = frozenset(int(x) for x in os.environ.get('QUICK_ADD_ROOTS', '').replace(' ', '').split(',')
                            if x.isdigit())
# ponytail: per-worker dict, like _BILLING_REFRESH_LAST; enough to stop a
# double tap or a stuck key from billing twice.
QUICK_ADD_COOLDOWN = 3
_QUICK_ADD_LAST = {}


def _quick_add_on(user):
    return bool(ANTHROPIC_API_KEY) and user.get('root_id') in QUICK_ADD_ROOTS


def _ask_claude(body, timeout=ANTHROPIC_TIMEOUT, beta=''):
    """One Messages API call; the parsed JSON reply. Raises on failure. Tests replace this."""
    headers = {'x-api-key': ANTHROPIC_API_KEY, 'anthropic-version': '2023-06-01',
               'content-type': 'application/json',
               'User-Agent': 'platoon-accountability/1.0 (+https://platoonmanager.com)'}
    if beta:
        headers['anthropic-beta'] = beta
    req = Request(ANTHROPIC_URL, method='POST', data=json.dumps(body).encode(), headers=headers)
    with urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


def _claude_cooldown(user):
    """None, or the 429 for a second read inside QUICK_ADD_COOLDOWN."""
    now = time.monotonic()
    wait = QUICK_ADD_COOLDOWN - (now - _QUICK_ADD_LAST.get(user['id'], -QUICK_ADD_COOLDOWN))
    if wait > 0:
        return jsonify({'error': 'One moment, still reading the last one.'}), 429, {'Retry-After': str(int(wait) + 1)}
    _QUICK_ADD_LAST[user['id']] = now
    return None


@app.route('/api/absences/quick', methods=['POST'])
@attached_required
def quick_add_absences():
    user = g.current_user
    if not _quick_add_on(user):
        return jsonify({'error': 'Not found'}), 404
    data = request.get_json(silent=True) or {}
    text = data.get('text')
    if not isinstance(text, str) or not text.strip():
        return jsonify({'error': 'Type what is happening first.'}), 400
    if len(text) > quick_add.MAX_TEXT:
        return jsonify({'error': f'Keep it under {quick_add.MAX_TEXT} characters.'}), 400
    conn = get_db()
    unit_id, err = _unit_gate(conn, data.get('unit_id'))
    if err:
        return err
    busy = _claude_cooldown(user)
    if busy:
        return busy
    ids = list(subtree_ids(conn, unit_id))
    roster = [dict(r) for r in conn.execute(
        'SELECT id, rank, last, first FROM personnel WHERE unit_id = ANY(%s) ORDER BY last, first', (ids,))]
    if not roster:
        return jsonify({'error': 'Nobody on this roster yet.'}), 400
    today = app_today()
    body = quick_add.build_request(text.strip(), today, roster,
                                   _get_tdy_list(conn, 'schools', unit_id), _get_tdy_list(conn, 'locations', unit_id))
    try:
        reply = _ask_claude(body)
    except (URLError, OSError, ValueError) as exc:
        app.logger.warning('quick add: Claude call failed for user %s: %s', user['id'], exc)
        return jsonify({'error': 'Could not reach Claude. Try again, or use Set Status.'}), 503
    proposals = quick_add.read_proposals(reply, {p['id'] for p in roster}, today)
    # The reply is untrusted: a non-object reply or usage is just no numbers.
    usage = reply.get('usage') if isinstance(reply, dict) else None
    usage = usage if isinstance(usage, dict) else {}
    app.logger.info('quick add: user %s unit %s -> %d proposals (%s in / %s out tokens)', user['id'], unit_id,
                    len(proposals), usage.get('input_tokens'), usage.get('output_tokens'))
    return jsonify({'proposals': proposals})


@app.route('/api/schedules/<int:event_id>', methods=['PUT'])
@attached_required
def update_scheduled_event(event_id):
    data = request.get_json() or {}
    conn = get_db()
    row = conn.execute('SELECT * FROM scheduled_events WHERE id = %s', (event_id,)).fetchone()
    if row is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(row['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    # Person first, then event, matching present marks and reconciliation.
    _person_or_none(conn, row['person_id'], for_update=True)
    row = conn.execute('SELECT * FROM scheduled_events WHERE id = %s', (event_id,)).fetchone()
    if row is None:
        return jsonify({'error': 'That absence is no longer on record.'}), 404
    if not can_access(row['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    if row['state'] == 'completed':
        return jsonify({'error': 'That absence is already over and can no longer be edited.'}), 400

    status = data['status'].strip() if isinstance(data.get('status'), str) else ''
    if status not in ABSENCE_STATUSES:
        return jsonify({'error': 'Invalid scheduled status'}), 400

    today = app_today()
    from_date, to_date, err = _absence_window(data, status, today)
    if err:
        return jsonify({'error': err}), 400
    notes = data.get('notes', '')
    clash = conn.execute(
        'SELECT 1 FROM scheduled_events WHERE person_id = %s AND status = %s '
        "AND from_date = %s AND to_date = %s AND id != %s AND state != 'completed'",
        (row['person_id'], status, from_date, to_date, event_id)
    ).fetchone()
    if clash:
        return jsonify({'error': 'That absence is already booked.'}), 409
    err = _filed_at_once(conn, row['person_id'], from_date, to_date, today, event_id)
    if err:
        return jsonify(err), 409

    conn.execute(
        'UPDATE scheduled_events SET status = %s, from_date = %s, to_date = %s, notes = %s, location = %s '
        'WHERE id = %s',
        (status, from_date, to_date, notes, data.get('location', ''), event_id)
    )

    # An edit can move the window in either direction; _sync_person_status
    # re-derives the row's state from its new dates and owns the display cache.
    _sync_person_status(conn, row['person_id'], today)
    updated = conn.execute('SELECT * FROM scheduled_events WHERE id = %s', (event_id,)).fetchone()
    person = conn.execute('SELECT rank, last FROM personnel WHERE id = %s', (row['person_id'],)).fetchone()
    who = f'{person["rank"]} {person["last"]}: ' if person else ''
    log_action('EDIT_SCHEDULE', f'{who}{status} {from_date} - {to_date or "open"}', row['unit_id'])
    return jsonify(dict(updated))


@app.route('/api/schedules/<int:event_id>', methods=['DELETE'])
@attached_required
def delete_scheduled_event(event_id):
    conn = get_db()
    row = conn.execute('SELECT * FROM scheduled_events WHERE id = %s', (event_id,)).fetchone()
    if row is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(row['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    person_id = row['person_id']
    _person_or_none(conn, person_id, for_update=True)
    row = conn.execute('SELECT * FROM scheduled_events WHERE id = %s', (event_id,)).fetchone()
    if row is None:
        return jsonify({'error': 'That absence is no longer on record.'}), 404
    if not can_access(row['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    conn.execute('DELETE FROM scheduled_events WHERE id = %s', (event_id,))
    # Cancelling an in-progress absence returns the soldier to duty.
    _sync_person_status(conn, person_id, app_today())
    log_action('DELETE_SCHEDULE', f'{row["status"]} on {row["from_date"]}', row['unit_id'])
    return jsonify({'success': True})


@app.route('/api/personnel/<int:person_id>', methods=['DELETE'])
@attached_required
def delete_person(person_id):
    conn = get_db()
    row = _person_or_none(conn, person_id, for_update=True)
    if row is None:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(row['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    log_action('DELETE_PERSON', f'{_display_name(row)}', row['unit_id'])
    conn.execute('DELETE FROM scheduled_events WHERE person_id = %s', (person_id,))
    conn.execute('DELETE FROM personnel_profile WHERE person_id = %s', (person_id,))
    conn.execute('DELETE FROM personnel WHERE id = %s', (person_id,))
    return jsonify({'success': True})


@app.route('/api/settings', methods=['GET'])
@attached_required
def get_settings():
    scope = _unit_scope(request.args.get('unit'))
    if scope is None:
        return jsonify({'error': 'Forbidden'}), 403
    unit_id, _ = scope
    conn = get_db()
    unit = _unit_row(conn, unit_id)
    return jsonify({
        'unit_name': unit['name'],
        'kind': unit['kind'],
        'tdy_schools': _get_tdy_list(conn, 'schools', unit_id),
        'tdy_locations': _get_tdy_list(conn, 'locations', unit_id),
        # One clock for the whole tenant, whichever unit was asked about.
        'timezone': app_timezone(),
    })


@app.route('/api/settings', methods=['PUT'])
@attached_required
def update_settings():
    scope = _unit_scope(request.args.get('unit'))
    if scope is None:
        return jsonify({'error': 'Forbidden'}), 403
    unit_id, _ = scope
    data = request.get_json() or {}
    conn = get_db()
    logs = []
    if 'timezone' in data:
        if not is_owner(g.current_user):
            return jsonify({'error': 'Only an owner can change the organization timezone.'}), 403
        try:
            new_tz, _ = validate_timezone(data['timezone'])
        except ValueError as exc:
            return jsonify({'error': str(exc)}), 400
        # The ON CONFLICT target is spelled exactly like the settings_scope_key
        # index expression: Postgres matches an expression index by the text of
        # the expression, not by what it evaluates to.
        conn.execute(
            'INSERT INTO settings (root_id, unit_id, key, value) VALUES (%s, NULL, %s, %s) '
            'ON CONFLICT (root_id, COALESCE(unit_id, 0), key) DO UPDATE SET value = EXCLUDED.value',
            (_root(), TIMEZONE_KEY, new_tz))
        g.tz = new_tz   # this request's own stamps use the new day from here on
        logs.append(('ORG_TIMEZONE', f'Organization timezone set to {new_tz}'))
    for field, kind in (('tdy_schools', 'schools'), ('tdy_locations', 'locations')):
        if field not in data:
            continue
        try:
            cleaned = _clean_tdy_list(data[field])
        except ValueError as exc:
            return jsonify({'error': str(exc)}), 400
        conn.execute(
            'INSERT INTO settings (root_id, unit_id, key, value) VALUES (%s, %s, %s, %s) '
            'ON CONFLICT (root_id, COALESCE(unit_id, 0), key) DO UPDATE SET value = EXCLUDED.value',
            (_root(), unit_id, f'tdy_{kind}', json.dumps(cleaned)))
        logs.append((f'Updated TDY {kind} list', f'{len(cleaned)} entries'))
    if 'unit_name' in data:
        return jsonify({'error': 'Rename the unit from the Units page.'}), 400
    for action, details in logs:
        log_action(action, details, unit_id)
    return get_settings()


# ── Audit log ──

@app.route('/api/audit', methods=['GET'])
@attached_required
def get_audit():
    raw = request.args.get('unit', '')
    if raw:
        scope = _unit_scope(raw)
        if scope is None:
            return jsonify({'error': 'Forbidden'}), 403
        ids = scope[1]
    else:
        ids = current_subtree()
    try:
        limit = max(1, min(int(request.args.get('limit', 200)), 5000))
    except ValueError:
        limit = 200
    conn = get_db()
    # Org-level rows (LOGIN, INVITE_*, BACKUP_*) belong to the tenant rather
    # than to any one unit; RLS already confines them to this root, so everyone
    # inside it sees them.
    rows = conn.execute(
        'SELECT * FROM audit_log WHERE (unit_id = ANY(%s) OR unit_id IS NULL) ORDER BY id DESC LIMIT %s',
        (list(ids), limit)
    ).fetchall()
    return jsonify([dict(r) for r in rows])


# ── Duty roster ──
# A duty assignment conflicts when the soldier has an absence covering that
# date. This is a pure READER of scheduled_events: coverage is decided by
# _derive_state(row, date) == 'active', the lifecycle's own rule for "this
# window contains this day" (empty from_date = already started, empty to_date =
# open-ended), so duty and the roster can never disagree about a date. Both live
# states are searched — 'scheduled' is the whole point, since duty is usually
# planned before the absence starts — while 'completed' is terminal history.

_MONTHS_UPPER = ('JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN',
                 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC')

ABSENCE_LABELS = {'tdy': 'TDY', 'leave': 'leave', 'pass': 'pass', 'other': 'other', 'ftr': 'FTR'}


def _short_date(value):
    """'2026-09-07' -> '7SEP', matching the frontend's formatDateShort()."""
    try:
        d = date.fromisoformat(value)
    except (TypeError, ValueError):
        return ''
    return f'{d.day}{_MONTHS_UPPER[d.month - 1]}'


def _absence_label(row):
    """An absence row in words, e.g. 'leave 7SEP-20SEP'."""
    start, end = _short_date(row['from_date']), _short_date(row['to_date'])
    if start and end:
        span = f'{start}-{end}'
    elif start:
        span = f'from {start}'
    elif end:
        span = f'until {end}'
    else:
        span = 'dates open'
    return f'{ABSENCE_LABELS.get(row["status"], row["status"])} {span}'


def _conflict_from(row):
    """Describe an absence row as a duty conflict, e.g. 'on leave 7SEP-20SEP'."""
    return {
        'status': row['status'],
        'from_date': row['from_date'],
        'to_date': row['to_date'],
        'label': f'on {_absence_label(row)}',
    }


def _duty_conflict(conn, person_id, date_str):
    """The absence covering date_str for this soldier, described, or None."""
    if not person_id or not date_str:
        return None
    rows = conn.execute(
        "SELECT * FROM scheduled_events WHERE person_id = %s AND state != 'completed' "
        'ORDER BY from_date, id', (person_id,)
    ).fetchall()
    return _conflict_among(rows, date_str)


def _conflict_among(rows, date_str):
    """The conflict among one soldier's live rows (ordered from_date, id)."""
    # Newest window wins when two overlap, the same tie-break _sync_person_status uses.
    covering = [r for r in rows if _derive_state(r, date_str) == 'active']
    return _conflict_from(covering[-1]) if covering else None


@app.route('/api/duty', methods=['GET'])
@attached_required
def get_duty():
    scope = _unit_scope(request.args.get('unit'))
    if scope is None:
        return jsonify({'error': 'Forbidden'}), 403
    _, ids = scope
    date_filter = request.args.get('date', '')
    if date_filter and not _iso_day(date_filter):
        return jsonify({'error': 'date must be YYYY-MM-DD'}), 400
    conn = get_db()
    if date_filter:
        rows = conn.execute(
            'SELECT * FROM duty_roster WHERE unit_id = ANY(%s) AND date = %s ORDER BY duty_type, id',
            (list(ids), date_filter)
        ).fetchall()
    else:
        rows = conn.execute(
            'SELECT * FROM duty_roster WHERE unit_id = ANY(%s) ORDER BY date DESC, duty_type, id LIMIT 90',
            (list(ids),)
        ).fetchall()
    # One query for every soldier on the page, not one per row.
    events = {}
    person_ids = list({r['person_id'] for r in rows if r['person_id']})
    if person_ids:
        for e in conn.execute(
                "SELECT * FROM scheduled_events WHERE person_id = ANY(%s) AND state != 'completed' "
                'ORDER BY from_date, id', (person_ids,)).fetchall():
            events.setdefault(e['person_id'], []).append(e)
    out = []
    for r in rows:
        entry = dict(r)
        entry['conflict'] = (_conflict_among(events.get(entry['person_id'], []), entry['date'])
                             if entry['person_id'] and entry['date'] else None)
        out.append(entry)
    return jsonify(out)


@app.route('/api/duty/conflicts', methods=['GET'])
@attached_required
def get_duty_conflicts():
    """Who in this unit's subtree is away on a given date, keyed by person id.

    Feeds the duty picker so a soldier reads as unavailable *before* you assign
    them, not after.
    """
    scope = _unit_scope(request.args.get('unit'))
    if scope is None:
        return jsonify({'error': 'Forbidden'}), 403
    _, ids = scope
    date_str = request.args.get('date', '') or app_today()
    if not _iso_day(date_str):
        return jsonify({'error': 'date must be YYYY-MM-DD'}), 400
    conn = get_db()
    rows = conn.execute(
        'SELECT s.* FROM scheduled_events s JOIN personnel p ON p.id = s.person_id '
        "WHERE p.unit_id = ANY(%s) AND s.state != 'completed' ORDER BY s.from_date, s.id",
        (list(ids),)
    ).fetchall()
    # Same ordering as _duty_conflict, so a later overlapping window wins here too.
    away = {str(r['person_id']): _conflict_from(r)
            for r in rows if _derive_state(r, date_str) == 'active'}
    return jsonify(away)


@app.route('/api/duty', methods=['POST'])
@attached_required
def add_duty():
    data = request.get_json() or {}
    if not can_access(data.get('unit_id')):
        return jsonify({'error': 'Forbidden'}), 403
    unit_id = int(data['unit_id'])
    conn = get_db()
    try:
        person_id = int(data.get('person_id'))
    except (TypeError, ValueError):
        person_id = 0
    person = _person_or_none(conn, person_id)
    if person is None or not can_access(person['unit_id']):
        return jsonify({'error': 'Pick a soldier from this unit.'}), 400
    # Reachable is not the same as belonging: an owner can see every soldier in
    # the tree, but booking one onto a unit they are not in is the pre-A1
    # "another platoon" mistake wearing a new name.
    if person['unit_id'] not in subtree_ids(conn, unit_id):
        return jsonify({'error': 'That soldier is not in this unit.'}), 400

    # The bulk route's rules: a canonical date, a named duty, short text notes.
    date_str = _iso_day(data.get('date'))
    duty_type = _duty_type(data.get('duty_type', 'CQ'))
    notes = data.get('notes', '')
    if not date_str or not duty_type or not isinstance(notes, str):
        return jsonify({'error': 'A duty needs a date (YYYY-MM-DD) and a duty name.'}), 400
    notes = notes.strip()[:DUTY_NOTES_MAX_LEN]
    # The entry is filed where the soldier actually is, not where the caller
    # was looking: that is what keeps it on their unit's roster after a move.
    # rank/last/first come from the database, never the client: they are a
    # snapshot so the entry still reads correctly once the soldier is gone.
    cur = conn.execute(
        'INSERT INTO duty_roster (date, unit_id, root_id, duty_type, person_id, rank, last, first, notes) '
        'VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id',
        (date_str, person['unit_id'], _root(), duty_type, person['id'],
         person['rank'], person['last'], person['first'], notes)
    )
    new_id = cur.fetchone()['id']
    row = dict(conn.execute('SELECT * FROM duty_roster WHERE id = %s', (new_id,)).fetchone())
    # Warn, never block: assigning someone who is away is sometimes the real
    # answer, and a tool that refuses just gets worked around.
    row['conflict'] = _duty_conflict(conn, person['id'], date_str)
    detail = f'{duty_type} on {date_str} — {person["rank"]} {person["last"]}'
    if row['conflict']:
        detail += f' (CONFLICT: {row["conflict"]["label"]})'
    log_action('ADD_DUTY', detail, person['unit_id'])
    return jsonify(row), 201


@app.route('/api/duty/<int:entry_id>', methods=['DELETE'])
@attached_required
def delete_duty(entry_id):
    conn = get_db()
    row = conn.execute('SELECT * FROM duty_roster WHERE id = %s', (entry_id,)).fetchone()
    if not row:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(row['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    log_action('DELETE_DUTY', f'{row["duty_type"]} on {row["date"]}', row['unit_id'])
    conn.execute('DELETE FROM duty_roster WHERE id = %s', (entry_id,))
    return jsonify({'success': True})


# ── Duty rotation ──
# POST /api/duty/rotation proposes (writes nothing); POST /api/duty/bulk saves
# whatever the leader kept of it, in one transaction. The fairness rule itself
# is duty_rotation.propose(), pure and tested on its own.
ROTATION_MAX_DAYS = 92
ROTATION_MAX_POOL = 200
DUTY_BULK_MAX = 200
DUTY_TYPE_MAX_LEN = 40
DUTY_NOTES_MAX_LEN = 200
DUTY_BULK_LOCK_KEY = 418762


def _iso_day(value):
    """value if it is a canonical YYYY-MM-DD, else None."""
    try:
        return value if isinstance(value, str) and date.fromisoformat(value).isoformat() == value else None
    except ValueError:
        return None


def _duty_type(value):
    value = value.strip() if isinstance(value, str) else ''
    return value if 0 < len(value) <= DUTY_TYPE_MAX_LEN else None


def _pool_in_unit(conn, unit_id, raw_ids):
    """The soldiers named by raw_ids, all of whom must be in unit_id's subtree
    (the add_duty rule), or None."""
    if not isinstance(raw_ids, list) or not raw_ids or len(raw_ids) > ROTATION_MAX_POOL \
            or not all(isinstance(i, int) and not isinstance(i, bool) for i in raw_ids):
        return None
    ids = list(dict.fromkeys(raw_ids))
    rows = conn.execute('SELECT id, rank, last, first, unit_id FROM personnel WHERE id = ANY(%s) AND unit_id = ANY(%s)',
                        (ids, list(subtree_ids(conn, unit_id)))).fetchall()
    by_id = {r['id']: r for r in rows}
    return [by_id[i] for i in ids] if len(by_id) == len(ids) else None


@app.route('/api/duty/rotation', methods=['POST'])
@attached_required
def propose_duty_rotation():
    data = request.get_json(silent=True) or {}
    conn = get_db()
    unit_id, err = _unit_gate(conn, data.get('unit_id'))
    if err:
        return err
    duty_type = _duty_type(data.get('duty_type'))
    start, end = _iso_day(data.get('from')), _iso_day(data.get('to'))
    if not duty_type:
        return jsonify({'error': 'Name the duty.'}), 400
    if not start or not end or end < start:
        return jsonify({'error': 'Choose a date range (YYYY-MM-DD, end on or after start).'}), 400
    span = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1
    if span > ROTATION_MAX_DAYS:
        return jsonify({'error': f'Plan {ROTATION_MAX_DAYS} days or fewer at a time.'}), 400
    holidays = data.get('holidays') or []
    if not isinstance(holidays, list) or not all(_iso_day(h) for h in holidays):
        return jsonify({'error': 'Holidays must be dates (YYYY-MM-DD).'}), 400
    pool = _pool_in_unit(conn, unit_id, data.get('person_ids'))
    if pool is None:
        return jsonify({'error': f'Pick 1 to {ROTATION_MAX_POOL} soldiers from this unit.'}), 400
    pool_ids = [p['id'] for p in pool]
    days = [(date.fromisoformat(start) + timedelta(days=i)).isoformat() for i in range(span)]

    # Every earlier turn of this duty counts, wherever it was filed: a duty
    # row follows its soldier when they move.
    history = [(r['person_id'], r['date']) for r in conn.execute(
        'SELECT person_id, date FROM duty_roster WHERE person_id = ANY(%s) AND duty_type = %s AND date < %s',
        (pool_ids, duty_type, start)).fetchall()]
    existing = {}
    for r in conn.execute(
            'SELECT date, rank, last, first FROM duty_roster WHERE unit_id = ANY(%s) AND duty_type = %s '
            'AND date >= %s AND date <= %s ORDER BY id', (list(subtree_ids(conn, unit_id)), duty_type, start, end)):
        existing.setdefault(r['date'], r)
    # The availability rule, whatever the state: a completed row still
    # answers for the days it covers (see get_availability).
    absences = {}
    for e in conn.execute(
            "SELECT * FROM scheduled_events WHERE person_id = ANY(%s) AND (from_date = '' OR from_date <= %s) "
            f"AND (to_date = '' OR to_date >= %s) AND {ENDED_TODAY_EXCLUSION} ORDER BY from_date, id",
            (pool_ids, end, start, app_today())).fetchall():
        absences.setdefault(e['person_id'], []).append(e)

    proposal = duty_rotation.propose(days, pool_ids, history, absences, holidays,
                                     data.get('separate_weekends', True) is not False, set(existing))
    away = {}
    for d in days:
        for pid, rows in absences.items():
            covering = [r for r in rows if duty_rotation.covers(r, d)]
            if covering:
                away.setdefault(d, {})[str(pid)] = _conflict_from(covering[-1])['label']
    for entry in proposal:
        if entry['date'] in existing:
            x = existing[entry['date']]
            entry['existing'] = f'{_display_name(x)}'.strip()
    tally = {}
    for pid, d in history:
        cat = duty_rotation.category(d, set(holidays), data.get('separate_weekends', True) is not False)
        tally.setdefault(str(pid), {}).setdefault(cat, 0)
        tally[str(pid)][cat] += 1
    return jsonify({'duty_type': duty_type, 'proposal': proposal, 'away': away, 'history': tally,
                    'pool': [{'id': p['id'], 'rank': p['rank'], 'last': p['last'], 'first': p['first']} for p in pool]})


@app.route('/api/duty/bulk', methods=['POST'])
@attached_required
def add_duty_bulk():
    data = request.get_json(silent=True) or {}
    conn = get_db()
    unit_id, err = _unit_gate(conn, data.get('unit_id'))
    if err:
        return err
    entries = data.get('entries')
    if not isinstance(entries, list) or not entries or len(entries) > DUTY_BULK_MAX:
        return jsonify({'error': f'Save 1 to {DUTY_BULK_MAX} duty entries at a time.'}), 400
    clean = []
    for i, e in enumerate(entries):
        if not isinstance(e, dict):
            return jsonify({'error': f'Entry {i + 1} is not an entry.'}), 400
        day, duty_type = _iso_day(e.get('date')), _duty_type(e.get('duty_type'))
        notes = e.get('notes', '')
        if not day or not duty_type or not isinstance(notes, str):
            return jsonify({'error': f'Entry {i + 1} needs a date (YYYY-MM-DD) and a duty.'}), 400
        clean.append((day, duty_type, e.get('person_id'), notes.strip()[:DUTY_NOTES_MAX_LEN]))
    pool = _pool_in_unit(conn, unit_id, [c[2] for c in clean])
    if pool is None:
        return jsonify({'error': 'Every entry needs a soldier from this unit.'}), 400
    person = {p['id']: p for p in pool}
    events = {}
    for e in conn.execute("SELECT * FROM scheduled_events WHERE person_id = ANY(%s) AND state != 'completed' "
                          'ORDER BY from_date, id', (list(person),)).fetchall():
        events.setdefault(e['person_id'], []).append(e)

    # Two racing copies of one Save would both pass the existence check below
    # and both insert. Serialise bulk saves per organization for the rest of
    # this transaction (per root rather than per unit: the same soldier can be
    # booked from a parent's page and a child's). The two-int key space never
    # meets init_db()'s single-bigint lock, and 418762 is not the
    # user-management key (418761).
    conn.execute('SELECT pg_advisory_xact_lock(%s, %s)', (DUTY_BULK_LOCK_KEY, _root()))
    created, skipped, conflicts = [], 0, 0
    for day, duty_type, pid, notes in clean:
        p = person[pid]
        # A double-tapped Save must not book every turn twice.
        if conn.execute('SELECT 1 FROM duty_roster WHERE date = %s AND duty_type = %s AND person_id = %s',
                        (day, duty_type, pid)).fetchone():
            skipped += 1
            continue
        row = dict(conn.execute(
            'INSERT INTO duty_roster (date, unit_id, root_id, duty_type, person_id, rank, last, first, notes) '
            'VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING *',
            (day, p['unit_id'], _root(), duty_type, pid, p['rank'], p['last'], p['first'], notes)).fetchone())
        # Warn, never block — the same rule as a single entry.
        row['conflict'] = _conflict_among(events.get(pid, []), day)
        conflicts += bool(row['conflict'])
        created.append(row)
    if created:
        log_action('ADD_DUTY_ROTATION', f'{len(created)} turns of {", ".join(sorted({c[1] for c in clean}))} '
                                        f'{clean[0][0]} - {clean[-1][0]}'
                                        + (f' ({conflicts} CONFLICT)' if conflicts else ''), unit_id)
    return jsonify({'created': len(created), 'skipped': skipped, 'entries': created}), 201 if created else 200


# ── Report history ──

def _import_timestamp(value):
    """A client-supplied created_at, normalised, or None to use the default.

    Only ever set by the localStorage import, and never trusted blindly: a value
    that does not parse, or one in the future, falls back to 'now'.
    """
    if not value or not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        return None
    # Stored stamps are wall-clock on the unit's own clock (app_stamp()), so
    # a zoned value — a browser's toISOString() is UTC — is converted onto it
    # first; one with no zone is taken as already local.
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(ZoneInfo(app_timezone()))
    stamp = parsed.strftime('%Y-%m-%d %H:%M:%S')
    return stamp if stamp <= app_stamp() else None


def _prune_report_history(conn, unit_id):
    """Keep only the most recent REPORT_HISTORY_MAX rows for a unit."""
    conn.execute(
        'DELETE FROM report_history WHERE unit_id = %s AND id NOT IN ('
        '  SELECT id FROM report_history WHERE unit_id = %s ORDER BY id DESC LIMIT %s'
        ')',
        (unit_id, unit_id, REPORT_HISTORY_MAX)
    )


@app.route('/api/reports', methods=['GET'])
@attached_required
def get_reports():
    scope = _unit_scope(request.args.get('unit'))
    if scope is None:
        return jsonify({'error': 'Forbidden'}), 403
    _, ids = scope
    conn = get_db()
    rows = conn.execute(
        # Which format it is, read off the text buildReport() writes: Detailed
        # has "N Assigned" on its third line, Strength a blank one and then the
        # counts. '' for anything else (a report saved before the formats).
        'SELECT id, unit_name, created_at, created_by, '
        "CASE WHEN split_part(text, chr(10), 3) LIKE '%% Assigned' THEN 'detailed' "
        "WHEN split_part(text, chr(10), 3) = '' AND text LIKE '%% Assigned, %% PDY%%' THEN 'strength' "
        "ELSE '' END AS format FROM report_history "
        'WHERE unit_id = ANY(%s) ORDER BY id DESC LIMIT %s',
        (list(ids), REPORT_HISTORY_MAX)
    ).fetchall()
    return jsonify([dict(r) for r in rows])


@app.route('/api/reports', methods=['POST'])
@attached_required
def add_report():
    data = request.get_json() or {}
    if not can_access(data.get('unit_id')):
        return jsonify({'error': 'Forbidden'}), 403
    unit_id = int(data['unit_id'])
    user = g.current_user
    text = (data.get('text') or '').strip()
    if not text:
        return jsonify({'error': 'Report text is required.'}), 400
    unit_name = (data.get('unit_name') or '').strip()
    # The one-time localStorage import sends the report's original save time.
    # Without it every migrated report lands stamped today, which makes the
    # history actively misleading for a record people read by date.
    # Otherwise it is now, in the UNIT's timezone. Not the column DEFAULT:
    # that now() runs in the db container, which is UTC, so a report generated
    # at 2130 Sunday would be filed under Monday — the wrong duty day, on a
    # page people read by date. See the Time section of CLAUDE.md.
    created_at = _import_timestamp(data.get('created_at')) or app_stamp()
    conn = get_db()
    cur = conn.execute(
        'INSERT INTO report_history (unit_id, root_id, unit_name, text, created_by, created_at) '
        'VALUES (%s, %s, %s, %s, %s, %s) RETURNING id',
        (unit_id, _root(), unit_name, text, user['username'], created_at)
    )
    new_id = cur.fetchone()['id']
    _prune_report_history(conn, unit_id)
    row = conn.execute('SELECT * FROM report_history WHERE id = %s', (new_id,)).fetchone()
    log_action('SAVE_REPORT', unit_name, unit_id)
    if not row:
        # Cannot happen with REPORT_HISTORY_MAX >= 1, but don't 500 if it ever does.
        return jsonify({'success': True}), 201
    return jsonify(dict(row)), 201


@app.route('/api/reports/<int:report_id>', methods=['GET'])
@attached_required
def get_report(report_id):
    conn = get_db()
    row = conn.execute('SELECT * FROM report_history WHERE id = %s', (report_id,)).fetchone()
    if not row:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(row['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    return jsonify(dict(row))


@app.route('/api/reports/<int:report_id>', methods=['DELETE'])
@attached_required
def delete_report(report_id):
    conn = get_db()
    row = conn.execute('SELECT * FROM report_history WHERE id = %s', (report_id,)).fetchone()
    if not row:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(row['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    # Your own report is yours to withdraw; everyone else's takes an owner.
    if row['created_by'] != g.current_user['username'] and not is_owner(g.current_user):
        return jsonify({'error': 'Forbidden'}), 403
    conn.execute('DELETE FROM report_history WHERE id = %s', (report_id,))
    log_action('DELETE_REPORT', row['unit_name'], row['unit_id'])
    return jsonify({'success': True})


# ── Full accountability (the 100% check) ──
# The rule and the report text are full_accountability.py; these routes feed
# it rows. A check never touches daily status: it reads personnel only to
# snapshot who is on it and what they were doing.

CHECK_LOCK_KEY = 418763
CHECK_HISTORY_MAX = 30
CHECK_MARKS_MAX = 500
_ENTRY_SNAPSHOT = ('unit_id', 'rank', 'last', 'first', 'status', 'from_date', 'to_date', 'detail')


def ancestor_ids(conn, unit_id):
    """The unit's strict ancestors, nearest first (RLS keeps them in-tenant)."""
    if unit_id is None:
        return []
    rows = conn.execute('''
        WITH RECURSIVE up AS (
            SELECT parent_id, 1 AS depth FROM units WHERE id = %s
            UNION ALL
            SELECT u.parent_id, up.depth + 1 FROM units u JOIN up ON u.id = up.parent_id
        ) SELECT parent_id FROM up WHERE parent_id IS NOT NULL ORDER BY depth
    ''', (unit_id,)).fetchall()
    return [r['parent_id'] for r in rows]


def _my_ancestors():
    if not hasattr(g, 'ancestors'):
        g.ancestors = set(ancestor_ids(get_db(), g.current_user['unit_id']))
    return g.ancestors


def _check_row(conn, check_id, lock=''):
    """The check if this caller may see it: its unit is in their subtree, or it
    is an ancestor of their unit (a squad leader works the company's check).
    Anything else, including another tenant's, is None -> 404."""
    row = conn.execute(
        'SELECT c.*, u.name AS unit_name FROM accountability_checks c '
        'JOIN units u ON u.id = c.unit_id WHERE c.id = %s' + (f' FOR {lock} OF c' if lock else ''),
        (check_id,)).fetchone()
    return row if row and _sees_check(row['unit_id']) else None


def _sees_check(unit_id):
    return can_access(unit_id) or unit_id in _my_ancestors()


def _open_checks_around(conn, unit_id, lock=''):
    """[(open check, scope)] on this unit ('own'), above it ('above', nearest
    first) and below it ('below'). A platoon may run its own check inside the
    company's, so a unit can have several: the first is the one that is its."""
    above = ancestor_ids(conn, unit_id)
    rows = conn.execute(
        'SELECT c.*, u.name AS unit_name FROM accountability_checks c JOIN units u ON u.id = c.unit_id '
        "WHERE c.unit_id = ANY(%s) AND c.closed_at = '' ORDER BY c.id" + (f' FOR {lock} OF c' if lock else ''),
        (list(subtree_ids(conn, unit_id)) + above,)).fetchall()
    near = {uid: i for i, uid in enumerate([unit_id] + above)}
    rows.sort(key=lambda r: (near.get(r['unit_id'], len(near)), r['id']))
    return [(r, 'own' if r['unit_id'] == unit_id else 'above' if r['unit_id'] in near else 'below') for r in rows]


def _check_counts(conn, check_ids):
    out = {cid: {'total': 0, 'accounted': 0, 'help': 0, 'unreached': 0, 'pending': 0} for cid in check_ids}
    if check_ids:
        for r in conn.execute('SELECT check_id, result, count(*) AS n FROM accountability_entries '
                              'WHERE check_id = ANY(%s) GROUP BY check_id, result', (list(check_ids),)):
            c = out[r['check_id']]
            c['total'] += r['n']
            c[r['result']] += r['n']
    return out


def _check_summary(row, counts):
    user = g.current_user
    is_open = row['closed_at'] == ''
    may = can_access(row['unit_id'])
    return {
        'id': row['id'], 'unit_id': row['unit_id'], 'unit_name': row['unit_name'],
        'title': row['title'], 'started_by': row['started_by'], 'started_at': row['started_at'],
        'closed_by': row['closed_by'], 'closed_at': row['closed_at'], 'open': is_open,
        'counts': counts,
        'can_close': is_open and may,
        'can_delete': may and (row['started_by'] == user['username'] or is_owner(user)),
    }


def _summaries(conn, rows):
    counts = _check_counts(conn, [r['id'] for r in rows])
    return [_check_summary(r, counts[r['id']]) for r in rows]


def _add_newcomers(conn, check, pids):
    """Someone new to the unit may not be on this check yet, if nobody has
    opened it since: without them a mark made on another check would be lost to
    this one. Everyone in the batch is locked on the way, in person-id order,
    since taking a newcomer before somebody with a lower id is a deadlock."""
    new = {r['id'] for r in conn.execute(
        'SELECT p.id FROM personnel p WHERE p.id = ANY(%s) AND p.unit_id = ANY(%s) AND NOT EXISTS '
        '(SELECT 1 FROM accountability_entries e WHERE e.check_id = %s AND e.person_id = p.id)',
        (pids, list(subtree_ids(conn, check['unit_id'])), check['id']))}
    for pid in sorted(pids) if new else ():
        if pid in new:
            _sync_check(conn, check, only=[pid])
        else:
            conn.execute('SELECT 1 FROM accountability_entries WHERE check_id = %s AND person_id = %s FOR UPDATE',
                         (check['id'], pid))


def _sync_check(conn, check, only=None):
    """Bring an open check's snapshot up to date with the roster: a pending
    entry for anyone now in the subtree who has none, a fresh rank/name/unit/
    status on everyone still in it, and unmarked entries of people who left
    dropped. A marked entry stays: it records that someone was reached.

    The caller holds the check row (FOR SHARE or FOR UPDATE) and has seen it
    open, so a close cannot slip in between. Only rows that are new or have
    changed are written, in person-id order: an upsert locks every row it
    meets even when its WHERE then skips it, and taking every entry's lock on
    every poll both serialised all readers and deadlocked against marks.

    only: just these people (_add_newcomers()); nobody is dropped."""
    if only is None:
        _reconcile_absences(conn, app_today())
    ids = list(subtree_ids(conn, check['unit_id']))
    snap = ', '.join(f'{c} = EXCLUDED.{c}' for c in _ENTRY_SNAPSHOT)
    live = ("p.unit_id, COALESCE(p.rank, ''), COALESCE(p.last, ''), COALESCE(p.first, ''), "
            "COALESCE(p.status, 'present'), COALESCE(p.from_date, ''), COALESCE(p.to_date, ''), "
            "COALESCE(p.notes, '')")
    stored = ', '.join(f'e.{c}' for c in _ENTRY_SNAPSHOT)
    conn.execute(
        'INSERT INTO accountability_entries '
        ' (check_id, person_id, root_id, unit_id, rank, last, first, status, from_date, to_date, detail) '
        f'SELECT %s, p.id, p.root_id, {live} FROM personnel p WHERE p.unit_id = ANY(%s) '
        ' AND (%s::int[] IS NULL OR p.id = ANY(%s::int[])) '
        ' AND NOT EXISTS (SELECT 1 FROM accountability_entries e WHERE e.check_id = %s '
        f'  AND e.person_id = p.id AND ({stored}) IS NOT DISTINCT FROM ({live})) '
        'ORDER BY p.id '
        f'ON CONFLICT (check_id, person_id) DO UPDATE SET {snap}',
        (check['id'], ids, only, only, check['id']))
    if only is not None:
        return
    conn.execute(
        'DELETE FROM accountability_entries WHERE check_id = %s AND person_id IN ('
        " SELECT e.person_id FROM accountability_entries e WHERE e.check_id = %s AND e.result = 'pending' "
        ' AND NOT EXISTS (SELECT 1 FROM personnel p WHERE p.id = e.person_id AND p.unit_id = ANY(%s)) '
        ' ORDER BY e.person_id FOR UPDATE)',
        (check['id'], check['id'], ids))


def _report_groups(conn, check):
    """(entry -> group key, [(key, label)] in tree order): each direct child
    of the check's unit (by name, as unitChildren() orders them), and HQ (key
    None) for anyone directly in it; [] when it has no children. Keyed on the
    unit id, so a child that is itself called "HQ" stays its own line."""
    rows = conn.execute('''
        WITH RECURSIVE t AS (
            SELECT id, id AS top, name FROM units WHERE parent_id = %s
            UNION ALL
            SELECT u.id, t.top, u.name FROM units u JOIN t ON u.parent_id = t.id
        ) SELECT id, top, name FROM t
    ''', (check['unit_id'],)).fetchall()
    top_of = {r['id']: r['top'] for r in rows}
    kids = sorted((r for r in rows if r['id'] == r['top']), key=lambda r: (r['name'].lower(), r['id']))
    groups = [(None, 'HQ')] + [(r['id'], r['name']) for r in kids] if kids else []
    return (lambda e: top_of.get(e['unit_id'])), groups


def _check_payload(conn, check):
    """The detail answer: summary, the entries this caller may see, the report."""
    today = app_today()
    rows = conn.execute(
        "SELECT e.*, COALESCE(u.name, '') AS unit_name, p.status AS live_status, p.present_date "
        'FROM accountability_entries e LEFT JOIN units u ON u.id = e.unit_id '
        'LEFT JOIN personnel p ON p.id = e.person_id '
        'WHERE e.check_id = %s', (check['id'],)).fetchall()
    is_open = check['closed_at'] == ''
    mine = current_subtree()
    entries = []
    for r in rows:
        if r['unit_id'] not in mine:
            continue
        e = {k: r[k] for k in ('person_id', 'unit_id', 'unit_name', 'rank', 'last', 'first', 'status',
                               'from_date', 'to_date', 'detail', 'result', 'method', 'note',
                               'marked_by', 'marked_at')}
        e['present_today'] = bool(is_open and r['live_status'] == 'present' and r['present_date'] == today)
        entries.append(e)
    entries.sort(key=full_accountability.rank_key)
    partial = not can_access(check['unit_id'])
    reported = check
    if partial:
        # Only the caller's own people are in it, so it is headed, and broken
        # down, as their unit and not as the whole check.
        own = conn.execute('SELECT id, name FROM units WHERE id = %s', (g.current_user['unit_id'],)).fetchone()
        reported = dict(check, unit_id=own['id'], unit_name=own['name'], part_of=check['unit_name'])
    group_of, groups = _report_groups(conn, reported)
    report = full_accountability.report_text(
        reported, entries, group_of, groups,
        now_label='' if not is_open else full_accountability.stamp_label(app_stamp()))
    # The other open checks these soldiers are on too: a mark here counts there.
    also = [c for c, _ in _open_checks_around(conn, check['unit_id'])
            if c['id'] != check['id'] and _sees_check(c['unit_id'])] if is_open else []
    return {
        'check': _check_summary(check, full_accountability.counts(rows)),
        'also_open': [{k: c[k] for k in ('id', 'unit_id', 'unit_name', 'title')} for c in also],
        'entries': entries,
        'partial': partial,
        'report': report,
    }


@app.route('/api/checks', methods=['GET'])
@attached_required
def list_checks():
    scope = _unit_scope(request.args.get('unit'))
    if scope is None:
        return jsonify({'error': 'Forbidden'}), 403
    unit_id, ids = scope
    conn = get_db()
    relevant = list(ids | set(ancestor_ids(conn, unit_id)))
    base = ('SELECT c.*, u.name AS unit_name FROM accountability_checks c '
            'JOIN units u ON u.id = c.unit_id WHERE c.unit_id = ANY(%s) ')
    around = _open_checks_around(conn, unit_id)
    closed_rows = conn.execute(base + "AND c.closed_at != '' ORDER BY c.id DESC LIMIT %s",
                               (relevant, CHECK_HISTORY_MAX)).fetchall()
    opened = [dict(s, scope=scope) for s, (_, scope) in zip(_summaries(conn, [c for c, _ in around]), around)]
    return jsonify({'open': opened, 'history': _summaries(conn, closed_rows)})


@app.route('/api/checks', methods=['POST'])
@attached_required
def start_check():
    data = request.get_json(silent=True) or {}
    conn = get_db()
    unit_id, err = _unit_gate(conn, data.get('unit_id'))
    if err:
        return err
    title = full_accountability.clean_title(data.get('title'))
    if title is None:
        return jsonify({'error': f'Keep the title under {full_accountability.TITLE_MAX} characters.'}), 400
    # One open check per unit. A platoon may run its own inside the company's:
    # it starts with everyone pending, and marks carry between them (mark_check).
    conn.execute('SELECT pg_advisory_xact_lock(%s, %s)', (CHECK_LOCK_KEY, _root()))
    clash = conn.execute(
        'SELECT c.*, u.name AS unit_name FROM accountability_checks c JOIN units u ON u.id = c.unit_id '
        "WHERE c.unit_id = %s AND c.closed_at = ''", (unit_id,)).fetchone()
    if clash:
        return jsonify({'error': 'check_open', 'check': _summaries(conn, [clash])[0],
                        'message': 'A full accountability check is already open for this unit.'}), 409
    new_id = conn.execute(
        'INSERT INTO accountability_checks (root_id, unit_id, title, started_by, started_at) '
        'VALUES (%s, %s, %s, %s, %s) RETURNING id',
        (_root(), unit_id, title, g.current_user['username'], app_stamp())).fetchone()['id']
    check = _check_row(conn, new_id)
    _sync_check(conn, check)
    log_action('CHECK_START', f'{check["unit_name"]}{": " + title if title else ""}', unit_id)
    return jsonify({'check': _summaries(conn, [check])[0]}), 201


@app.route('/api/checks/<int:check_id>', methods=['GET'])
@attached_required
def get_check(check_id):
    conn = get_db()
    # FOR SHARE: readers do not block each other, but a close in flight is
    # waited for, and the open/closed answer below is the one that holds.
    check = _check_row(conn, check_id, lock='SHARE')
    if not check:
        return jsonify({'error': 'Not found'}), 404
    if check['closed_at'] == '':
        _sync_check(conn, check)
    return jsonify(_check_payload(conn, check))


@app.route('/api/checks/<int:check_id>/marks', methods=['POST'])
@attached_required
def mark_check(check_id):
    data = request.get_json(silent=True) or {}
    marks = data.get('marks')
    if not isinstance(marks, list) or not marks or len(marks) > CHECK_MARKS_MAX:
        return jsonify({'error': f'Send 1 to {CHECK_MARKS_MAX} marks at a time.'}), 400
    clean = []
    for m in marks:
        parsed, err = full_accountability.validate_mark(m)
        if err:
            return jsonify({'error': err}), 400
        if m.get('seen_result') is not None and m['seen_result'] not in full_accountability.RESULTS:
            return jsonify({'error': 'Unknown seen_result.'}), 400
        if any(not isinstance(m.get(k) or '', str) for k in ('seen_marked_by', 'seen_marked_at')):
            return jsonify({'error': 'seen_marked_by and seen_marked_at must be text.'}), 400
        clean.append(parsed)
    conn = get_db()
    # FOR SHARE: marks wait for a close in flight, and a close waits for them.
    # Every open check that could cover the same soldiers is locked with it, in
    # id order, so two leaders marking on different ones cannot cross.
    check = _check_row(conn, check_id)
    if not check:
        return jsonify({'error': 'Not found'}), 404
    covering = {c['id']: c for c, _ in _open_checks_around(conn, check['unit_id'], lock='SHARE')}
    if check_id not in covering:
        if not _check_row(conn, check_id):
            return jsonify({'error': 'Not found'}), 404   # deleted while this waited
        return jsonify({'error': 'check_closed', 'message': 'This check is closed.'}), 409
    pids = [m[0] for m in clean]
    found, elsewhere = {}, []
    for cid in sorted(covering):
        if cid != check_id:
            _add_newcomers(conn, covering[cid], pids)
        on_it = {r['person_id']: r for r in conn.execute(
            'SELECT person_id, unit_id, rank, last, result, method, note, marked_by, marked_at '
            'FROM accountability_entries WHERE check_id = %s AND person_id = ANY(%s) '
            'ORDER BY person_id FOR UPDATE', (cid, pids))}
        if cid == check_id:
            found = on_it
        else:
            elsewhere.append((cid, on_it))
    if any(pid not in found for pid in pids):
        return jsonify({'error': 'Someone in this batch is not on this check.'}), 400
    if any(not can_access(found[pid]['unit_id']) for pid in pids):
        return jsonify({'error': 'Forbidden'}), 403
    # A sender says which result it was looking at (the way a present mark
    # carries seen_status): a tap on a list seconds old must not replace
    # another leader's "needs help" unseen. An Undo also says whose mark it
    # takes back, and when it was made: the same result with a newer note is
    # another leader's mark. All optional; nothing is written.
    changed = {m['person_id'] for m in marks for k in ('result', 'marked_by', 'marked_at')
               if m.get('seen_' + k) is not None and m['seen_' + k] != found[m['person_id']][k]}
    if changed:
        payload = _check_payload(conn, check)
        return jsonify({'error': 'mark_changed', 'message': 'Another leader has changed this since.',
                        'report': payload['report'],
                        'entries': [e for e in payload['entries'] if e['person_id'] in changed]}), 409
    user, stamp = g.current_user['username'], app_stamp()
    # Person-id order, the same order the sync locks in, so two writers
    # cannot each hold a row the other wants.
    for pid, result, method, note in sorted(clean, key=lambda m: m[0]):
        cleared = result == 'pending'
        # Reached for the platoon's check is reached for the company's.
        on = [check_id] + [cid for cid, on_it in elsewhere if pid in on_it
                           and full_accountability.carries(found[pid], on_it[pid], result)]
        conn.execute(
            'UPDATE accountability_entries SET result = %s, method = %s, note = %s, '
            'marked_by = %s, marked_at = %s WHERE check_id = ANY(%s) AND person_id = %s',
            (result, method, note, '' if cleared else user, '' if cleared else stamp, on, pid))
    names = [f'{found[pid]["rank"]} {found[pid]["last"]} {result}' for pid, result, _, _ in clean[:5]]
    more = f' (+{len(clean) - 5} more)' if len(clean) > 5 else ''
    log_action('CHECK_MARK', f'{check["title"] or check["unit_name"]}: {", ".join(names)}{more}', check['unit_id'])
    payload = _check_payload(conn, check)
    wanted = set(pids)
    # The report too: it is copied straight after a mark, and must include it.
    return jsonify({'check': payload['check'], 'report': payload['report'],
                    'entries': [e for e in payload['entries'] if e['person_id'] in wanted]})


# Quick mark: a pasted list, or a photo of one, read by Claude into who on this
# check it says is accounted for (rule: quick_mark.py). Writes nothing: the
# client marks the matches through .../marks. Same switch and the same payer as
# quick add. The photo goes to Claude and is not stored or logged here.
QUICK_MARK_TIMEOUT = 26     # a photo takes longer than a sentence; still under gunicorn's 30 s


def _quick_mark_image(raw):
    """(base64 JPEG or '', None), or (None, error message)."""
    if raw is None or raw == '':
        return '', None
    if not isinstance(raw, str) or len(raw) > quick_mark.MAX_IMAGE_BYTES * 4 // 3 + 4:
        return None, 'That photo is too large.'
    try:
        data = base64.b64decode(raw, validate=True)
    except (binascii.Error, ValueError):
        data = b''
    return (raw, None) if data.startswith(b'\xff\xd8\xff') else (None, 'That photo could not be read. Send a JPEG.')


@app.route('/api/checks/<int:check_id>/read-list', methods=['POST'])
@attached_required
def read_check_list(check_id):
    user = g.current_user
    if not _quick_add_on(user):
        return jsonify({'error': 'Not found'}), 404
    # A body with no Content-Length is refused with an oversized one: reading
    # it to find out how long it is would be the thing this guards against.
    if request.content_length is None or \
            request.content_length > quick_mark.MAX_IMAGE_BYTES * 4 // 3 + 8 * quick_mark.MAX_TEXT:
        return jsonify({'error': 'That is too large to read. Try a smaller photo.'}), 413
    data = request.get_json(silent=True)
    data = data if isinstance(data, dict) else {}
    text = data.get('text') or ''
    if not isinstance(text, str) or len(text) > quick_mark.MAX_TEXT:
        return jsonify({'error': f'Keep the list under {quick_mark.MAX_TEXT} characters.'}), 400
    text = text.strip()
    image, bad = _quick_mark_image(data.get('image'))
    if bad:
        return jsonify({'error': bad}), 400
    if not text and not image:
        return jsonify({'error': 'Paste a list or add a photo first.'}), 400
    conn = get_db()
    # No row lock: this answer takes many seconds and must hold up nobody's marks.
    check = _check_row(conn, check_id)
    if not check:
        return jsonify({'error': 'Not found'}), 404
    if check['closed_at'] != '':
        return jsonify({'error': 'check_closed', 'message': 'This check is closed.'}), 409
    mine = current_subtree()
    people = [dict(r) for r in conn.execute(
        'SELECT person_id, unit_id, rank, last, first FROM accountability_entries '
        'WHERE check_id = %s ORDER BY last, first, person_id', (check_id,)) if r['unit_id'] in mine]
    if not people:
        return jsonify({'error': 'Nobody on this check yet.'}), 400
    busy = _claude_cooldown(user)
    if busy:
        return busy
    try:
        reply = _ask_claude(quick_mark.build_request(text, image, people),
                            timeout=QUICK_MARK_TIMEOUT, beta=quick_mark.BETA)
    except (URLError, OSError, ValueError) as exc:
        app.logger.warning('quick mark: Claude call failed for user %s: %s', user['id'], exc)
        slow = isinstance(exc, TimeoutError) or isinstance(getattr(exc, 'reason', None), TimeoutError)
        return jsonify({'error': 'That took too long to read. Try a shorter list, or one page at a time.' if slow
                        else 'Could not reach Claude. Try again, or mark them by hand.'}), 503
    found = quick_mark.read_matches(reply, people)
    usage = reply.get('usage') if isinstance(reply, dict) else None
    usage = usage if isinstance(usage, dict) else {}
    app.logger.info('quick mark: user %s check %s %s -> %s matched, %s to check, stop %s (%s in / %s out tokens)',
                    user['id'], check_id, 'photo' if image else 'text',
                    len(found['matched']) if found else 'no answer', len(found['check']) if found else '-',
                    reply.get('stop_reason') if isinstance(reply, dict) else None,
                    usage.get('input_tokens'), usage.get('output_tokens'))
    if found is None:
        return jsonify({'error': 'Claude could not read that. Try again, or mark them by hand.'}), 503
    return jsonify(found)


@app.route('/api/checks/<int:check_id>/close', methods=['POST'])
@attached_required
def close_check(check_id):
    conn = get_db()
    check = _check_row(conn, check_id, lock='UPDATE')
    if not check:
        return jsonify({'error': 'Not found'}), 404
    if not can_access(check['unit_id']):
        return jsonify({'error': 'Forbidden'}), 403
    if check['closed_at'] != '':
        return jsonify({'error': 'check_closed', 'message': 'This check is already closed.'}), 409
    _sync_check(conn, check)
    conn.execute('UPDATE accountability_checks SET closed_by = %s, closed_at = %s WHERE id = %s',
                 (g.current_user['username'], app_stamp(), check_id))
    check = _check_row(conn, check_id)
    payload = _check_payload(conn, check)
    c = payload['check']['counts']
    log_action('CHECK_CLOSE', f'{check["title"] or check["unit_name"]}: '
               f'{full_accountability.accounted_for(c)}/{c["total"]} accounted for', check['unit_id'])
    return jsonify({'check': payload['check'], 'report': payload['report']})


@app.route('/api/checks/<int:check_id>', methods=['DELETE'])
@attached_required
def delete_check(check_id):
    conn = get_db()
    check = _check_row(conn, check_id, lock='UPDATE')
    if not check:
        return jsonify({'error': 'Not found'}), 404
    user = g.current_user
    if not can_access(check['unit_id']) or not (check['started_by'] == user['username'] or is_owner(user)):
        return jsonify({'error': 'Forbidden'}), 403
    conn.execute('DELETE FROM accountability_checks WHERE id = %s', (check_id,))
    log_action('CHECK_DELETE', check['title'] or check['unit_name'], check['unit_id'])
    return jsonify({'success': True})


# ── Backup / Restore ──

@app.route('/api/backup', methods=['GET'])
@attached_required
def export_backup():
    from flask import Response
    conn = get_db()
    ids = list(current_subtree())
    units = conn.execute('SELECT * FROM units WHERE id = ANY(%s) ORDER BY id', (ids,)).fetchall()
    slug_of = {u['id']: u['slug'] for u in units}

    def with_unit(rows):
        out = []
        for r in rows:
            d = dict(r)
            d['unit'] = slug_of.get(d.pop('unit_id'))
            d.pop('root_id', None)
            out.append(d)
        return out

    payload = {
        'version': 3,
        'exported_at': app_stamp(),
        'root_unit': next(u['slug'] for u in units if u['id'] == g.current_user['unit_id']),
        'units': [{'slug': u['slug'], 'parent_slug': slug_of.get(u['parent_id']),
                   'kind': u['kind'], 'name': u['name']} for u in units],
        'personnel': with_unit(conn.execute(
            'SELECT * FROM personnel WHERE unit_id = ANY(%s) ORDER BY id', (ids,)).fetchall()),
        'personnel_profile': [dict(r) for r in conn.execute(
            'SELECT pp.* FROM personnel_profile pp JOIN personnel p ON p.id = pp.person_id '
            'WHERE p.unit_id = ANY(%s) ORDER BY pp.person_id', (ids,)).fetchall()],
        'scheduled_events': with_unit(conn.execute(
            'SELECT * FROM scheduled_events WHERE unit_id = ANY(%s) ORDER BY id', (ids,)).fetchall()),
        'duty_roster': with_unit(conn.execute(
            'SELECT * FROM duty_roster WHERE unit_id = ANY(%s) ORDER BY id', (ids,)).fetchall()),
        'report_history': with_unit(conn.execute(
            'SELECT * FROM report_history WHERE unit_id = ANY(%s) ORDER BY id', (ids,)).fetchall()),
        # The organization-wide settings (unit_id NULL — the clock) belong to
        # the whole tenant, so only a backup taken from the top carries them.
        'settings': [{'unit': slug_of.get(r['unit_id']), 'key': r['key'], 'value': r['value']}
                     for r in conn.execute(
                         'SELECT unit_id, key, value FROM settings '
                         'WHERE unit_id = ANY(%s) OR (unit_id IS NULL AND %s)',
                         (ids, is_owner(g.current_user))).fetchall()],
    }
    for row in payload['personnel_profile']:
        row.pop('root_id', None)
    # Full accountability checks, each carrying its entries: a check's
    # entries all sit inside the check's own subtree, so a check in this
    # subtree is exported whole.
    checks = with_unit(conn.execute(
        'SELECT * FROM accountability_checks WHERE unit_id = ANY(%s) ORDER BY id', (ids,)).fetchall())
    entries_of = {}
    for e in with_unit(conn.execute(
            'SELECT e.* FROM accountability_entries e JOIN accountability_checks c ON c.id = e.check_id '
            'WHERE c.unit_id = ANY(%s) ORDER BY e.check_id, e.person_id', (ids,)).fetchall()):
        entries_of.setdefault(e.pop('check_id'), []).append(e)
    for c in checks:
        c['entries'] = entries_of.get(c.pop('id'), [])
    payload['accountability_checks'] = checks
    if is_owner(g.current_user):
        # Billing rides along as four optional keys: the mode and the trial
        # stamps, never a Stripe id or status — a restored copy must not be
        # able to claim someone else's subscription.
        users = conn.execute(
            'SELECT u.username, u.email, u.full_name, u.clerk_user_id, u.unit_id, u.role, u.is_active, '
            's.billing_mode, s.trial_started_at, s.trial_ends_at, s.extended_at, '
            'n.accountability_enabled AS notify_accountability_enabled, '
            'n.accountability_time AS notify_accountability_time, '
            'n.digest_enabled AS notify_digest_enabled, n.digest_time AS notify_digest_time '
            'FROM users u LEFT JOIN subscriptions s ON s.user_id = u.id '
            'LEFT JOIN notification_prefs n ON n.user_id = u.id '
            "WHERE u.clerk_user_id != '' AND u.unit_id = ANY(%s) ORDER BY u.id", (ids,)).fetchall()
        payload['users'] = with_unit(users)
        for row in payload['users']:
            for k in ('trial_started_at', 'trial_ends_at', 'extended_at'):
                if row.get(k) is not None:
                    row[k] = row[k].isoformat()
            if row['notify_accountability_enabled'] is None:
                for k in NOTIFY_BACKUP_KEYS:
                    row.pop(k)
    log_action('BACKUP_EXPORT', f'{len(payload["personnel"])} personnel, {len(units)} units')
    body = json.dumps(payload, indent=2)
    return Response(body, mimetype='application/json',
                    headers={'Content-Disposition': f'attachment; filename=platoon-backup-{app_today()}.json'})


def _restored_stamp(value, ceiling):
    """A trial stamp off an uploaded backup, never later than `ceiling`.

    None when the key is absent or the value is not a date — what the caller
    does with that is the caller's decision, and differs per column.
    """
    if not value:
        return None
    try:
        dt = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return min(dt, ceiling)


@app.route('/api/backup/restore', methods=['POST'])
@owner_required
def import_backup():
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict) or payload.get('version') != 3:
        return jsonify({'error': 'This file predates the unit tree; restore it before the A1 migration, '
                                 'or export a fresh version 3 backup.'}), 400
    conn = get_db()
    root_id = _root()
    ids = list(current_subtree())
    skipped_rows = 0

    def rows_of(key):
        """The file's list under key, objects only. The file is user input: a
        hand-edited one must lose its junk rows into skipped_rows, never 500."""
        nonlocal skipped_rows
        rows = payload.get(key)
        if not isinstance(rows, list):
            return []
        keep = [r for r in rows if isinstance(r, dict)]
        skipped_rows += len(rows) - len(keep)
        return keep

    # The file's column names are attacker-supplied JSON keys, and they are
    # interpolated into the INSERT (a placeholder cannot stand in for an
    # identifier). Only real columns of the target table get through.
    known_columns = {}

    def columns_of(table):
        if table not in known_columns:
            known_columns[table] = {r['column_name'] for r in conn.execute(
                'SELECT column_name FROM information_schema.columns '
                'WHERE table_schema = current_schema() AND table_name = %s', (table,)).fetchall()}
        return known_columns[table]

    # 1. Units: match by slug within this tree, create the missing ones under
    #    their parent (parents first — the export lists them in id order, which
    #    is creation order, so a parent always precedes its child).
    existing = {u['slug']: u['id'] for u in conn.execute(
        'SELECT id, slug FROM units WHERE id = ANY(%s)', (ids,)).fetchall()}
    created_units = 0
    #    The file's slug is user input and it becomes a URL, so it goes through
    #    the same normaliser creation uses: `admin` is the platform
    #    dashboard's own route and a unit holding it could never be opened
    #    again, and `../x` or `<script>` are not slugs at all. `existing` stays
    #    keyed on the FILE's slug, because every other row in the file — every
    #    soldier, setting, user and duty turn — names its unit by that string;
    #    only what gets STORED changes.
    for u in rows_of('units'):
        if not isinstance(u.get('slug'), str) or not u['slug']:
            skipped_rows += 1
            continue
        if u['slug'] in existing:
            continue
        stored = slugify(u['slug'])
        if stored in existing:
            # An earlier restore of this same file already renamed it. Re-use
            # that unit instead of making another copy on every restore.
            existing[u['slug']] = existing[stored]
            continue
        # The same name rule create_unit applies; a kind the app does not
        # know falls back to the default this restore always used.
        name = ' '.join(u['name'].split())[:80] if isinstance(u.get('name'), str) else ''
        if not name:
            skipped_rows += 1
            continue
        kind = u.get('kind') if u.get('kind') in UNIT_KINDS else 'platoon'
        parent_slug = u.get('parent_slug')
        parent_id = (existing.get(parent_slug) if isinstance(parent_slug, str) else None) \
            or g.current_user['unit_id']
        row = conn.execute(
            'INSERT INTO units (parent_id, root_id, kind, name, slug) VALUES (%s, %s, %s, %s, %s) RETURNING id',
            (parent_id, root_id, kind, name,
             unique_slug(conn, root_id, u['slug']))).fetchone()
        existing[u['slug']] = row['id']
        created_units += 1
    g.pop('subtree', None)
    ids = list(current_subtree())

    # 2. Replace the subtree's data. Lock people before their dependent rows,
    # in the same ascending order reconciliation takes across the tenant.
    conn.execute('SELECT id FROM personnel WHERE unit_id = ANY(%s) ORDER BY id FOR UPDATE',
                 (ids,)).fetchall()
    # FK cascade takes profiles and events with personnel.
    conn.execute('DELETE FROM duty_roster WHERE unit_id = ANY(%s)', (ids,))
    conn.execute('DELETE FROM report_history WHERE unit_id = ANY(%s)', (ids,))
    # Cascades to the entries.
    conn.execute('DELETE FROM accountability_checks WHERE unit_id = ANY(%s)', (ids,))
    conn.execute('DELETE FROM personnel WHERE unit_id = ANY(%s)', (ids,))
    conn.execute('DELETE FROM settings WHERE unit_id = ANY(%s)', (ids,))

    resync = set()
    skipped_units = set()
    # The file's personnel id -> the id that soldier actually got here. A
    # dependent row's person_id is just a number out of the file, and
    # personnel(id) is a *global* primary key: a profile or event whose person
    # was skipped either aborts the whole restore on the foreign key, or — when
    # that id happens to belong to another organization — lands on their
    # soldier carrying our root_id, because referential integrity is checked
    # outside the RLS policies. So dependents are only ever written through
    # this map. An id-less personnel row gets an id nobody in the file can
    # name, so its dependents have nothing to attach to either.
    restored_people = {}
    person_statuses = ('present',) + ABSENCE_STATUSES

    def file_id(r):
        """The row's id if it is a positive integer, else None."""
        v = r.get('id')
        return v if isinstance(v, int) and not isinstance(v, bool) and v > 0 else None

    def unit_id_for(row):
        unit = row.get('unit') if isinstance(row.get('unit'), str) else None
        uid = existing.get(unit)
        if uid is None:
            skipped_units.add(unit)
        return uid

    def insert_one(table, d):
        """The new id; None when ON CONFLICT swallowed it; False when the
        database refused the row (a hand-edited value of the wrong type or
        size) — under a savepoint, so that row is lost and not the restore."""
        cols = ', '.join(f'"{c}"' for c in d)
        conn.execute('SAVEPOINT r')
        try:
            row = conn.execute(f'INSERT INTO {table} ({cols}) VALUES ({", ".join(["%s"] * len(d))}) '
                               'ON CONFLICT DO NOTHING RETURNING id', tuple(d.values())).fetchone()
        except psycopg.Error:
            conn.execute('ROLLBACK TO SAVEPOINT r')
            return False
        conn.execute('RELEASE SAVEPOINT r')
        return row['id'] if row else None

    def insert_rows(table, rows, drop=('unit',), id_map=None):
        """The file's ids are kept where they are free, so an ordinary
        restore round-trips every soldier's URL. Ids are global, though:
        restoring one organization's export into another while the first
        still holds them used to be a UniqueViolation and a 500. Such a row
        now takes a fresh id instead, and id_map says which.

        A file id is kept only if the shared sequence has already reached it.
        Explicit ids never advance the sequence, and this used to wind it past
        the file's largest id — so one hand-edited id of 2147483647 pinned the
        sequence at INT max and every later insert, in every tenant, failed.
        An id past the sequence's current value takes a fresh one instead;
        an ordinary round trip is unaffected, because its rows existed and so
        their ids are already behind the sequence."""
        nonlocal skipped_rows
        allowed = columns_of(table)
        seq = f"pg_get_serial_sequence('{table}', 'id')"
        ceiling = conn.execute(f'SELECT nextval({seq}) AS n').fetchone()['n'] \
            if any(file_id(r) for r in rows) else 0
        n = 0
        for r in rows:
            uid = unit_id_for(r)
            if uid is None:
                skipped_rows += 1
                continue
            d = {k: v for k, v in r.items() if k not in drop and k in allowed}
            fid = file_id(r)
            if fid is None or fid > ceiling:
                d.pop('id', None)
            d['unit_id'] = uid
            d['root_id'] = root_id
            new_id = insert_one(table, d)
            if new_id is None and 'id' in d:
                d.pop('id')
                new_id = insert_one(table, d)
            if not new_id:
                # None: only scheduled_events_live_dedupe gets here — the file
                # repeats a live absence it already holds. False: a refused row.
                skipped_rows += 1
                continue
            if id_map is not None and fid is not None:
                id_map[fid] = new_id
            n += 1
        if any('id' in r for r in rows):
            resync.add(table)
        return n

    def attached(rows, required):
        """Only the rows naming a soldier this restore actually put back.

        `required` is False for duty_roster, whose person_id is deliberately
        nullable — an old duty turn keeps its name snapshot with no soldier.
        """
        nonlocal skipped_rows
        keep = []
        for r in rows:
            person_id = r.get('person_id')
            if isinstance(person_id, int) and person_id in restored_people:
                keep.append(dict(r, person_id=restored_people[person_id]))
            elif person_id is None and not required:
                keep.append(r)
            else:
                skipped_rows += 1
        return keep

    def restore_checks(checks):
        """Full accountability checks with their entries. A check always takes
        a fresh id (nothing links to one); an entry is written only through
        the restored-people map, and one whose soldier is not in the file, or
        whose result, method or text the app would not write, is skipped."""
        nonlocal skipped_rows
        texts = ('rank', 'last', 'first', 'status', 'from_date', 'to_date', 'detail',
                 'note', 'marked_by', 'marked_at')
        for c in checks:
            uid = unit_id_for(c)
            title = full_accountability.clean_title(c.get('title'))
            if uid is None or title is None or not isinstance(c.get('started_at'), str) \
                    or not all(isinstance(c.get(k, ''), str) for k in ('started_by', 'closed_by', 'closed_at')):
                skipped_rows += 1
                continue
            conn.execute('SAVEPOINT r')
            try:
                cid = conn.execute(
                    'INSERT INTO accountability_checks (root_id, unit_id, title, started_by, started_at, '
                    'closed_by, closed_at) VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id',
                    (root_id, uid, title, c.get('started_by', ''), c['started_at'],
                     c.get('closed_by', ''), c.get('closed_at', ''))).fetchone()['id']
            except psycopg.Error:
                # A second open check on the same unit.
                conn.execute('ROLLBACK TO SAVEPOINT r')
                skipped_rows += 1
                continue
            conn.execute('RELEASE SAVEPOINT r')
            entries = c.get('entries') if isinstance(c.get('entries'), list) else []
            for e in attached([e for e in entries if isinstance(e, dict)], True):
                euid = unit_id_for(e)
                if euid is None or e.get('result', 'pending') not in full_accountability.RESULTS \
                        or e.get('method', '') not in full_accountability.METHODS \
                        or len(e.get('note') or '') > full_accountability.NOTE_MAX \
                        or not all(isinstance(e.get(k, ''), str) for k in texts):
                    skipped_rows += 1
                    continue
                d = {k: e.get(k, '') for k in texts}
                d.update(check_id=cid, person_id=e['person_id'], root_id=root_id, unit_id=euid,
                         result=e.get('result', 'pending'), method=e.get('method', ''),
                         status=e.get('status') or 'present')
                conn.execute('SAVEPOINT r')
                try:
                    conn.execute(f'INSERT INTO accountability_entries ({", ".join(d)}) '
                                 f'VALUES ({", ".join(["%s"] * len(d))}) ON CONFLICT DO NOTHING',
                                 tuple(d.values()))
                except psycopg.Error:
                    conn.execute('ROLLBACK TO SAVEPOINT r')
                    skipped_rows += 1
                else:
                    conn.execute('RELEASE SAVEPOINT r')

    people = []
    for r in rows_of('personnel'):
        # status is the display cache the roster renders; a value the app
        # would never write drops the row (and so its dependents) here.
        if r.get('status', 'present') in person_statuses:
            # A junk flag is not worth the soldier: fall back to the default.
            if not isinstance(r.get('no_formation', False), bool):
                r = {k: v for k, v in r.items() if k != 'no_formation'}
            people.append(r)
        else:
            skipped_rows += 1
    n_people = insert_rows('personnel', people, id_map=restored_people)
    profile_cols = columns_of('personnel_profile')
    for r in attached(rows_of('personnel_profile'), True):
        d = {k: v for k, v in r.items() if k in profile_cols and k != 'id'}
        # Normalise through the same gate PUT .../profile uses, but a backup
        # round-trips what the database held: a value saved before today's
        # rules (an old date format, a short phone) is kept as it was stored,
        # not thrown away. Only a value that is not text is dropped.
        original = {f: d[f] for f in PROFILE_FIELDS if f in d}
        fields = dict(original)
        for field, _msg in validation.validate_profile(fields):
            if isinstance(original[field], str):
                fields[field] = original[field]
            else:
                del fields[field]
                d.pop(field, None)
        d.update(fields)
        d['root_id'] = root_id
        cols = ', '.join(f'"{c}"' for c in d)
        conn.execute('SAVEPOINT r')
        try:
            conn.execute(f'INSERT INTO personnel_profile ({cols}) VALUES ({", ".join(["%s"] * len(d))}) '
                         'ON CONFLICT (person_id) DO NOTHING', tuple(d.values()))
        except psycopg.Error:
            conn.execute('ROLLBACK TO SAVEPOINT r')
            skipped_rows += 1
        else:
            conn.execute('RELEASE SAVEPOINT r')
    # An absence is only ever one of the app's statuses and states, over
    # canonical dates (to_date may be open): everything downstream compares
    # these as strings. Anything else drops its own row.
    events = []
    for r in rows_of('scheduled_events'):
        if r.get('status') not in ABSENCE_STATUSES \
                or r.get('state', 'scheduled') not in ('scheduled', 'active', 'completed') \
                or not _iso_day(r.get('from_date')) \
                or not (r.get('to_date', '') == '' or _iso_day(r.get('to_date'))):
            skipped_rows += 1
            continue
        # series_id is only a grouping key, but the file is user input: anything
        # that is not one this app would mint is dropped, keeping the absence.
        events.append(dict(r, series_id=r['series_id'] if isinstance(r.get('series_id'), str)
                           and SERIES_ID_RE.fullmatch(r['series_id']) else None))
    insert_rows('scheduled_events', attached(events, True))
    insert_rows('duty_roster', attached(rows_of('duty_roster'), False))
    insert_rows('report_history', rows_of('report_history'))
    restore_checks(rows_of('accountability_checks'))
    for s in rows_of('settings'):
        unit = s.get('unit')
        if not (unit is None or isinstance(unit, str)) or not isinstance(s.get('key'), str) \
                or not isinstance(s.get('value'), str):
            skipped_rows += 1
            continue
        uid = existing.get(unit) if unit else None
        if unit and uid is None:
            continue
        if uid is None and s['key'] != TIMEZONE_KEY:
            continue
        value = s['value']
        if s['key'] == TIMEZONE_KEY:
            # Read on every request as the duty day's clock; a bad one would
            # only ever fall back with a warning, so refuse it at the door.
            try:
                value = validate_timezone(value)[0]
            except ValueError:
                skipped_rows += 1
                continue
        if s['key'] == LOGO_KEY:
            # A backup file is user input, so its logo goes through the same
            # gate a PUT does. One rotten value drops its own row and is
            # counted — it must not take the whole restore down with it.
            try:
                raw, _, _ = _validate_logo_png(value)
            except ValueError:
                skipped_rows += 1
                continue
            value = base64.b64encode(raw).decode('ascii')
        conn.execute(
            'INSERT INTO settings (root_id, unit_id, key, value) VALUES (%s, %s, %s, %s) '
            'ON CONFLICT (root_id, COALESCE(unit_id, 0), key) DO UPDATE SET value = EXCLUDED.value',
            (root_id, uid, s['key'], value))

    skipped_users = []
    # A backup file is attacker-supplied: /api/backup/restore is only
    # @owner_required, so an owner can hand-edit an export. billing_mode
    # belongs to billing_set_mode behind @platform_admin_required, so 'comped'
    # off the wire becomes 'default'; the trial stamps are clamped so a
    # restore can never buy more trial than a fresh account gets. extended_at
    # is taken as it stands — it only ever removes an entitlement, and a row
    # that carries one is allowed the extension days it already bought.
    trial_ceiling = billing_rules.utcnow() + billing_rules.TRIAL_DAYS * billing_rules.DAY
    extended_ceiling = trial_ceiling + billing_rules.EXTENSION_DAYS * billing_rules.DAY
    for u in rows_of('users'):
        # Never the caller's own row: a backup taken before a promotion would
        # otherwise demote the very owner running the restore.
        if u.get('username') == g.current_user['username']:
            continue
        uid = existing.get(u['unit']) if isinstance(u.get('unit'), str) else None
        role = u.get('role', 'leader')
        # Same rules update_user applies: a real role, and owner only at the root.
        if uid is None or not u.get('clerk_user_id') or role not in ROLES \
                or ('is_active' in u and not isinstance(u['is_active'], bool)) \
                or (role == 'owner' and uid != root_id):
            skipped_users.append(u.get('username'))
            continue
        # users.username is unique across every tenant, and RLS hides the row
        # holding it — so ON CONFLICT DO UPDATE on another tenant's username
        # raises and would abort the whole restore. A savepoint per user turns
        # that into one reported skip.
        conn.execute('SAVEPOINT u')
        try:
            new_id = conn.execute(
                'INSERT INTO users (username, password_hash, clerk_user_id, email, full_name, unit_id, role, root_id, is_active) '
                'VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) '
                'ON CONFLICT (username) DO UPDATE SET unit_id = EXCLUDED.unit_id, role = EXCLUDED.role, '
                'is_active = CASE WHEN %s THEN EXCLUDED.is_active ELSE users.is_active END '
                'RETURNING id',
                (u['username'], PLACEHOLDER_PASSWORD_HASH, u['clerk_user_id'], u.get('email', ''),
                 u.get('full_name', ''), uid, role, root_id, u.get('is_active', True), 'is_active' in u)).fetchone()['id']
            if u.get('billing_mode') in billing_rules.MODES or u.get('trial_ends_at'):
                ceiling = extended_ceiling if u.get('extended_at') else trial_ceiling
                # The floor matters as much as the ceiling: a missing or
                # unparseable end date used to be written as NULL, which
                # _billing_row's backfill never repairs (it only fires on a
                # NULL trial_started_at) and billing_state reads as a trial
                # with TRIAL_DAYS left — for ever. A restored trial always has
                # an end, and it is never later than a fresh one's.
                #
                # Only for an account that has no row yet. One that exists is
                # the live record: overwriting it let a restore re-open a
                # trial that had ended (any stored end below the ceiling),
                # clear an extended_at so it could be bought again, or flip a
                # 'billed' account the operator set back to 'default'.
                #
                # These are still the file's dates. For a login the trial
                # ledger already knows, the ledger wins at that person's first
                # request (_inherit_trial): the ledger is only ever read by the
                # caller's own Clerk id, never by one out of this file.
                conn.execute(
                    'INSERT INTO subscriptions (user_id, root_id, billing_mode, trial_started_at, trial_ends_at, extended_at) '
                    'VALUES (%s, %s, %s, %s, %s, %s) '
                    'ON CONFLICT (user_id) DO NOTHING',
                    (new_id, root_id, u.get('billing_mode') if u.get('billing_mode') in ('default', 'billed') else 'default',
                     _restored_stamp(u.get('trial_started_at'), ceiling),
                     _restored_stamp(u.get('trial_ends_at'), ceiling) or ceiling,
                     u.get('extended_at') or None))
            # Notification preferences ride on the user row too; the file is
            # user input, so they pass the same check a PUT does or are left out.
            if any(k in u for k in NOTIFY_BACKUP_KEYS):
                prefs, bad = _notify_prefs_from({k[len('notify_'):]: u.get(k) for k in NOTIFY_BACKUP_KEYS if k in u})
                if bad:
                    skipped_rows += 1
                else:
                    _save_notify_prefs(conn, new_id, root_id, prefs)
        except psycopg.Error:
            conn.execute('ROLLBACK TO SAVEPOINT u')
            skipped_users.append(u.get('username'))
        else:
            conn.execute('RELEASE SAVEPOINT u')

    # GENERATED BY DEFAULT AS IDENTITY does not advance for explicit ids (A0
    # lesson), so the sequence has to be wound past everything this restore
    # claimed. COALESCE(MAX(id), 1) alone is the A0 form and is wrong here:
    # RLS hides every other tenant's rows, so the visible maximum can sit far
    # below where the shared sequence actually stands, and setval() would wind
    # it *backwards* onto ids another organization already holds. nextval() is
    # the floor — the sequence only ever moves forward.
    for table in resync:
        seq = f"pg_get_serial_sequence('{table}', 'id')"
        conn.execute(f'SELECT setval({seq}, GREATEST(nextval({seq}), '
                     f'COALESCE((SELECT MAX(id) FROM {table}), 1)), true)')
    log_action('BACKUP_RESTORE', f'{n_people} personnel, {created_units} units created, '
                                 f'{skipped_rows} rows skipped, {len(skipped_users)} users skipped')
    return jsonify({'success': True, 'personnel': n_people, 'units_created': created_units,
                    'skipped_units': sorted(u for u in skipped_units if u),
                    'skipped_rows': skipped_rows, 'skipped_users': skipped_users})


# ── Email notifications ──
# Inert unless RESEND_API_KEY and NOTIFY_FROM are both set. There is no
# background worker: POST /api/cron/notify is driven by a systemd timer
# (scripts/platoon-notify.timer) every five minutes and authenticated only by
# the CRON_SECRET header. It has no session and no tenant, so it asks the one
# SECURITY DEFINER function auth_notify_roots() which roots have anybody
# opted in, then declares each tenant in turn and does everything else under
# RLS like any request would.
RESEND_API_KEY = os.environ.get('RESEND_API_KEY', '').strip()
NOTIFY_FROM = os.environ.get('NOTIFY_FROM', '').strip()
CRON_SECRET = os.environ.get('CRON_SECRET', '').strip()
RESEND_API_URL = 'https://api.resend.com/emails'
RESEND_TIMEOUT = 10
# ponytail: a cron run sends serially inside one gunicorn request (30s worker
# timeout). No new send starts after this many seconds; whatever is left is
# unclaimed and goes on the next 5-minute tick. Move sending to a queue if a
# tick ever routinely defers.
NOTIFY_RUN_BUDGET = 15
NOTIFY_RULES = ('accountability', 'digest')
NOTIFY_BACKUP_KEYS = ('notify_accountability_enabled', 'notify_accountability_time',
                      'notify_digest_enabled', 'notify_digest_time')
HHMM_RE = re.compile(r'([01][0-9]|2[0-3]):[0-5][0-9]')
NOTIFY_DEFAULTS = {'accountability_enabled': False, 'accountability_time': '09:00',
                   'digest_enabled': False, 'digest_time': '06:00'}


def email_enabled():
    return bool(RESEND_API_KEY and NOTIFY_FROM)


def _notify_prefs_from(data):
    """(prefs, error) from a request body or a backup row: every key optional,
    booleans must be booleans and times HH:MM."""
    prefs = {}
    for key, default in NOTIFY_DEFAULTS.items():
        if key not in data:
            continue
        value = data[key]
        if isinstance(default, bool) and not isinstance(value, bool):
            return None, f'{key} must be true or false.'
        if isinstance(default, str) and not (isinstance(value, str) and HHMM_RE.fullmatch(value)):
            return None, f'{key} must be a time (HH:MM, 24-hour).'
        prefs[key] = value
    return prefs, None


def _load_notify_prefs(conn, user_id):
    row = conn.execute('SELECT * FROM notification_prefs WHERE user_id = %s', (user_id,)).fetchone()
    return {k: row[k] for k in NOTIFY_DEFAULTS} if row else dict(NOTIFY_DEFAULTS)


def _save_notify_prefs(conn, user_id, root_id, prefs):
    merged = {**_load_notify_prefs(conn, user_id), **prefs}
    conn.execute(
        'INSERT INTO notification_prefs (user_id, root_id, accountability_enabled, accountability_time, '
        'digest_enabled, digest_time) VALUES (%s, %s, %s, %s, %s, %s) '
        'ON CONFLICT (user_id) DO UPDATE SET accountability_enabled = EXCLUDED.accountability_enabled, '
        'accountability_time = EXCLUDED.accountability_time, digest_enabled = EXCLUDED.digest_enabled, '
        'digest_time = EXCLUDED.digest_time',
        (user_id, root_id, merged['accountability_enabled'], merged['accountability_time'],
         merged['digest_enabled'], merged['digest_time']))
    return merged


@app.route('/api/me/notifications', methods=['GET'])
@attached_required
def get_notify_prefs():
    return jsonify({**_load_notify_prefs(get_db(), g.current_user['id']),
                    'email_enabled': email_enabled(), 'email': g.current_user.get('email') or ''})


@app.route('/api/me/notifications', methods=['PUT'])
@attached_required
def put_notify_prefs():
    prefs, err = _notify_prefs_from(request.get_json(silent=True) or {})
    if err:
        return jsonify({'error': err}), 400
    merged = _save_notify_prefs(get_db(), g.current_user['id'], _root(), prefs)
    log_action('NOTIFY_PREFS', ', '.join(f'{k}={v}' for k, v in merged.items()), g.current_user['unit_id'])
    return jsonify({**merged, 'email_enabled': email_enabled(), 'email': g.current_user.get('email') or ''})


def cron_secret_required(f):
    """The timer's only credential. 404 while CRON_SECRET is unset, so an
    instance that never configured it does not even admit the route exists."""
    @wraps(f)
    def decorated(*args, **kwargs):
        if not CRON_SECRET:
            return jsonify({'error': 'Not found'}), 404
        given = request.headers.get('X-Cron-Secret', '')
        if not hmac.compare_digest(given.encode(), CRON_SECRET.encode()):
            return jsonify({'error': 'Forbidden'}), 403
        return f(*args, **kwargs)
    return decorated


def _send_email(to, subject, text, html_body):
    """One message through Resend's HTTP API. True on a 2xx; raises otherwise.
    Tests replace this."""
    req = Request(RESEND_API_URL, method='POST', data=json.dumps({
        'from': NOTIFY_FROM, 'to': [to], 'subject': subject, 'text': text, 'html': html_body}).encode(),
        headers={'Authorization': f'Bearer {RESEND_API_KEY}', 'Content-Type': 'application/json',
                 # Cloudflare fronts some APIs and refuses urllib's default agent (1010).
                 'User-Agent': 'platoon-accountability/1.0 (+https://platoonmanager.com)'})
    with urlopen(req, timeout=RESEND_TIMEOUT) as resp:
        return 200 <= resp.status < 300


def _who(p):
    return _display_name(p)


def _render_email(title, sections, link):
    """(text, html) for a title and [(heading, [line, ...]), ...]. Every
    string is data and is escaped for the HTML half."""
    text = [title, '']
    body = [f'<h2 style="font-family:sans-serif">{html.escape(title)}</h2>']
    for heading, lines in sections:
        text.append(heading)
        text.extend(f'  {line}' for line in lines)
        text.append('')
        body.append(f'<h3 style="font-family:sans-serif">{html.escape(heading)}</h3><ul>'
                    + ''.join(f'<li>{html.escape(line)}</li>' for line in lines) + '</ul>')
    text.append(link)
    body.append(f'<p><a href="{html.escape(link, quote=True)}">{html.escape(link)}</a></p>')
    text.append('\nYou get this because you turned it on under Preferences.')
    body.append('<p style="color:#667085;font-size:12px">You get this because you turned it on '
                'under Preferences.</p>')
    return '\n'.join(text), ''.join(body)


def _accountability_email(conn, unit, ids, today, hhmm):
    people = conn.execute('SELECT rank, last, first, status, present_date FROM personnel WHERE unit_id = ANY(%s) '
                          'ORDER BY rank, last, first', (list(ids),)).fetchall()
    missing = [p for p in people if p['status'] == 'present' and p['present_date'] != today]
    if not missing:
        return None
    title = f'Accountability not complete: {unit["name"]}, {today}'
    text, body = _render_email(
        title, [(f'{len(missing)} of {len(people)} still unaccounted for at {hhmm}', [_who(p) for p in missing])],
        f'{APP_URL}/{unit["slug"]}/accountability')
    return title, text, body


def _digest_email(conn, unit, ids, today):
    yesterday = (date.fromisoformat(today) - timedelta(days=1)).isoformat()
    # Same-day states are noise here: every "late" yesterday would be "back today".
    same_day = ('late', 'excused')
    events = conn.execute(
        'SELECT s.status, s.from_date, s.to_date, s.state, p.rank, p.last, p.first FROM scheduled_events s '
        'JOIN personnel p ON p.id = s.person_id WHERE s.unit_id = ANY(%s) AND s.status != ALL(%s) '
        'AND (s.to_date = %s OR s.from_date = %s) ORDER BY p.rank, p.last, p.first',
        (list(ids), list(same_day), yesterday, today)).fetchall()
    back = [f'{_who(e)} ({ABSENCE_LABELS.get(e["status"], e["status"])} ended {_short_date(e["to_date"])})'
            for e in events if e['to_date'] == yesterday]
    leaving = [f'{_who(e)} ({ABSENCE_LABELS.get(e["status"], e["status"])}'
               + (f' until {_short_date(e["to_date"])})' if e['to_date'] else ', open-ended)')
               for e in events if e['from_date'] == today and e['state'] != 'completed']
    # "Overdue" cannot be an active row past its end (reconciliation completes
    # it), so it is the roster's own word: an absence still cached past its
    # end date, or FTR.
    overdue = [f'{_who(p)} ({ABSENCE_LABELS.get(p["status"], p["status"])}'
               + (f', due back after {_short_date(p["to_date"])})' if p['status'] != 'ftr' else ')')
               for p in conn.execute(
                   'SELECT rank, last, first, status, to_date FROM personnel WHERE unit_id = ANY(%s) '
                   "AND (status = 'ftr' OR (status = ANY(%s) AND to_date != '' AND to_date < %s)) "
                   'ORDER BY rank, last, first', (list(ids), list(ABSENCE_STATUSES), today)).fetchall()]
    sections = [(h, lines) for h, lines in (('Due back today', back), ('Starting an absence today', leaving),
                                            ('Overdue or FTR', overdue)) if lines]
    if not sections:
        return None
    title = f'Morning digest: {unit["name"]}, {today}'
    text, body = _render_email(title, sections, f'{APP_URL}/{unit["slug"]}/accountability')
    return title, text, body


def _notify_root(conn, root_id, totals):
    """Every due rule of every opted-in account in one tenant. Commits as it
    goes: a claim is committed BEFORE the send, so a crash or a second timer
    run can never mail the same thing twice (at-most-once, by design — a
    missed alert beats a flood)."""
    def declare():
        set_tenant(conn, root_id)
    declare()
    g.tz = _tenant_timezone(conn, root_id)
    now = app_now()
    today, hhmm = now.date().isoformat(), now.strftime('%H:%M')
    _reconcile_absences(conn, today)   # what a roster read would do first
    prefs = conn.execute(
        'SELECT n.*, u.email, u.unit_id FROM notification_prefs n JOIN users u ON u.id = n.user_id '
        "WHERE u.unit_id IS NOT NULL AND u.email != '' AND u.clerk_user_id != '' AND u.is_active "
        'AND (n.accountability_enabled OR n.digest_enabled) ORDER BY n.user_id').fetchall()
    for p in prefs:
        sub = conn.execute('SELECT * FROM subscriptions WHERE user_id = %s', (p['user_id'],)).fetchone()
        if sub and _billing_verdict(dict(sub), p)['state'] == 'LOCKED':
            continue   # a lapsed account gets no roster by email either
        for rule in NOTIFY_RULES:
            if not p[f'{rule}_enabled'] or hhmm < p[f'{rule}_time']:
                continue
            if conn.execute('SELECT 1 FROM notification_sends WHERE user_id = %s AND rule = %s AND duty_day = %s',
                            (p['user_id'], rule, today)).fetchone():
                continue
            unit = _unit_row(conn, p['unit_id'])
            ids = subtree_ids(conn, p['unit_id'])
            message = (_accountability_email(conn, unit, ids, today, hhmm) if rule == 'accountability'
                       else _digest_email(conn, unit, ids, today))
            if message is None and rule == 'accountability':
                continue   # complete for now; a soldier added later is still worth an alert
            if message is not None and time.monotonic() > totals['deadline']:
                totals['deferred'] += 1   # unclaimed, so the next tick sends it
                continue
            claimed = conn.execute(
                'INSERT INTO notification_sends (user_id, root_id, rule, duty_day, sent_at, result) '
                'VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING user_id',
                (p['user_id'], root_id, rule, today, app_stamp(), 'claimed' if message else 'nothing to send'))
            conn.commit()
            declare()
            if not claimed.fetchone() or message is None:
                continue
            subject, text, body = message
            try:
                ok = _send_email(p['email'], subject.replace('\n', ' '), text, body)
            except Exception as exc:
                app.logger.warning('notification %s for user %s failed: %s', rule, p['user_id'], exc)
                ok = False
            conn.execute('UPDATE notification_sends SET result = %s WHERE user_id = %s AND rule = %s AND duty_day = %s',
                         ('sent' if ok else 'failed', p['user_id'], rule, today))
            conn.commit()
            declare()
            totals['sent' if ok else 'failed'] += 1


@app.route('/api/cron/notify', methods=['POST'])
@cron_secret_required
def cron_notify():
    if not email_enabled():
        return jsonify({'email': 'disabled', 'roots': 0, 'sent': 0, 'failed': 0})
    conn = get_db()
    set_tenant(conn, None)
    roots = [r['root_id'] for r in conn.execute('SELECT auth_notify_roots() AS root_id').fetchall()]
    totals = {'email': 'enabled', 'roots': len(roots), 'sent': 0, 'failed': 0, 'deferred': 0,
              'deadline': time.monotonic() + NOTIFY_RUN_BUDGET}
    for root_id in roots:
        try:
            _notify_root(conn, root_id, totals)
            conn.commit()
        except Exception:
            # One tenant's bad data must not stop everyone else's alerts.
            conn.rollback()
            app.logger.exception('notifications for root %s failed', root_id)
    set_tenant(conn, None)
    totals.pop('deadline')
    return jsonify(totals)


@app.route('/api/activate-scheduled', methods=['POST'])
@attached_required
def activate_scheduled():
    today_str = app_today()
    conn = get_db()
    result = _reconcile_absences(conn, today_str)
    return jsonify(result)


# ── Reset route ──

@app.route('/api/reset', methods=['POST'])
@attached_required
def reset_day():
    data = request.get_json() or {}
    unit_id = data.get('unit_id')
    conn = get_db()
    if unit_id:
        scope = _unit_scope(unit_id)
        if scope is None:
            return jsonify({'error': 'Forbidden'}), 403
        unit_id, ids = scope
        conn.execute('SELECT id FROM personnel WHERE unit_id = ANY(%s) ORDER BY id FOR UPDATE',
                     (list(ids),)).fetchall()
        conn.execute(
            "UPDATE personnel SET present_date = '' WHERE status = 'present' AND unit_id = ANY(%s)",
            (list(ids),)
        )
    else:
        # A whole-organization reset touches every unit; only an owner may do
        # it. RLS is what bounds the unscoped UPDATE to this tenant.
        if not is_owner(g.current_user):
            return jsonify({'error': 'Forbidden'}), 403
        conn.execute('SELECT id FROM personnel ORDER BY id FOR UPDATE').fetchall()
        conn.execute("UPDATE personnel SET present_date = '' WHERE status = 'present'")
    log_action('RESET_DAY', f'Day reset for unit: {unit_id or "all"}', unit_id)
    return jsonify({'success': True})


# ── Absence reconciliation (runs from every roster read) ──

def _absence_audit(conn, action, row, details):
    # The scope comes off the event row itself: this runs from reconciliation,
    # which has no request user, and root_id must match the row RLS is holding
    # this transaction to or the whole request aborts.
    conn.execute(
        'INSERT INTO audit_log (user_id, username, action, details, unit_id, root_id, timestamp) '
        'VALUES (0, %s, %s, %s, %s, %s, %s)',
        ('system', action, details, row['unit_id'], row['root_id'], app_stamp())
    )


def _derive_state(row, today_str):
    """The state a live absence row should be in today, from its dates alone.

    An empty from_date means "already started" and an empty to_date means
    "open-ended" — the two bounds are optional in the same way.
    """
    if row['to_date'] and row['to_date'] < today_str:
        return 'completed'
    if row['from_date'] and row['from_date'] > today_str:
        return 'scheduled'
    return 'active'


def _end_running_absence(conn, person_id, today_str):
    """Close out whatever absence is running when a soldier is marked present.

    Marking someone present used to leave the active scheduled_events row alone,
    so the roster said 'present' while an absence was still running underneath —
    and weeks later the roster produced an ABSENCE_COMPLETE for an absence that
    was never recorded as taken. Coming back is an early return: the absence
    ends yesterday — or today, for one that only began today, which is every
    late and excused: it happened, so it stays as history rather than ending
    before its own start. One that had not started yet was a mis-entry, so it
    goes.

    Returns the number of rows closed or removed.
    """
    yesterday = (date.fromisoformat(today_str) - timedelta(days=1)).isoformat()
    running = conn.execute(
        "SELECT * FROM scheduled_events WHERE person_id = %s AND state = 'active'",
        (person_id,)
    ).fetchall()
    for row in running:
        if row['from_date'] and row['from_date'] > today_str:
            conn.execute('DELETE FROM scheduled_events WHERE id = %s', (row['id'],))
            _absence_audit(conn, 'ABSENCE_CANCELLED', row,
                           f'person {person_id}: {row["status"]} from {row["from_date"]} '
                           'removed — marked present before it began')
        else:
            end = today_str if row['from_date'] == today_str else yesterday
            conn.execute(
                "UPDATE scheduled_events SET to_date = %s, state = 'completed' WHERE id = %s",
                (end, row['id'])
            )
            _absence_audit(conn, 'ABSENCE_ENDED_EARLY', row,
                           f'person {person_id}: {row["status"]} cut short at {end} '
                           '— marked present')
    return len(running)


def _sync_person_status(conn, person_id, today_str):
    """THE single owner of personnel's absence display cache.

    Re-derives each of this person's live scheduled_events rows from its dates —
    in both directions, so an edit that pushes a window into the future demotes
    an active row back to 'scheduled' — then writes
    personnel.status/from_date/to_date/notes from the one absence that is current
    today, or clears them back to 'present' when none is. Nothing else may write
    those four columns for an absence reason.

    'completed' is terminal: history rows are never resurrected.

    Returns {'activated': n, 'completed': n} counting only the date-driven
    transitions, which are the ones that get an audit row.
    """
    # Serialize the whole person/absence lifecycle, including roster reads
    # that activate today's scheduled rows, in one consistent lock order.
    if _person_or_none(conn, person_id, for_update=True) is None:
        return {'activated': 0, 'completed': 0}
    live = conn.execute(
        "SELECT * FROM scheduled_events WHERE person_id = %s AND state != 'completed' "
        'ORDER BY from_date, id', (person_id,)
    ).fetchall()

    # Only one absence can be current; the newest window wins and the rest are
    # filed as history, otherwise a stale row would later "return" the soldier
    # mid-absence.
    current_ids = [r['id'] for r in live if _derive_state(r, today_str) == 'active']
    winner_id = current_ids[-1] if current_ids else None

    activated = completed = 0
    winner_is_new = False
    for r in live:
        natural = _derive_state(r, today_str)
        want = 'completed' if (natural == 'active' and r['id'] != winner_id) else natural
        if want == r['state']:
            continue
        conn.execute('UPDATE scheduled_events SET state = %s WHERE id = %s', (want, r['id']))
        if want == 'active':
            winner_is_new = True
            activated += 1
            _absence_audit(conn, 'ABSENCE_ACTIVATE', r,
                           f'person {r["person_id"]}: {r["status"]} from {r["from_date"]}')
        elif r['state'] == 'active' and natural == 'completed':
            completed += 1
            _absence_audit(conn, 'ABSENCE_COMPLETE', r,
                           f'person {r["person_id"]}: {r["status"]} ended {r["to_date"]}')

    person = conn.execute('SELECT status FROM personnel WHERE id = %s', (person_id,)).fetchone()
    if person is None:
        return {'activated': activated, 'completed': completed}
    # Only ever overwrite a cached absence (or a fresh activation). That leaves a
    # soldier someone marked present by hand alone until the absence that is
    # still running actually ends.
    cached_absence = person['status'] in ABSENCE_STATUSES
    if winner_id is not None:
        if winner_is_new or cached_absence:
            w = next(r for r in live if r['id'] == winner_id)
            conn.execute(
                'UPDATE personnel SET status=%s, from_date=%s, to_date=%s, notes=%s WHERE id=%s',
                (w['status'], w['from_date'], w['to_date'], w['notes'], person_id)
            )
    elif cached_absence:
        conn.execute(
            "UPDATE personnel SET status='present', from_date='', to_date='', notes='' WHERE id = %s",
            (person_id,)
        )
    return {'activated': activated, 'completed': completed}


def _reconcile_absences(conn, today_str):
    """Advance the absence lifecycle for everyone whose live rows are due to move.

    This runs on every roster read, so it first asks SQL which people have a
    live row whose state _derive_state() would change today (the CASE is the
    same bounds), or more than one current row — the two things
    _sync_person_status() acts on — and syncs only them. A settled roster is
    one query.
    """
    totals = {'activated': 0, 'completed': 0}
    people = conn.execute(
        'WITH live AS ('
        ' SELECT person_id, state,'
        "  CASE WHEN to_date != '' AND to_date < %(today)s THEN 'completed'"
        "       WHEN from_date != '' AND from_date > %(today)s THEN 'scheduled'"
        "       ELSE 'active' END AS want"
        " FROM scheduled_events WHERE state != 'completed')"
        ' SELECT person_id FROM live GROUP BY person_id'
        " HAVING bool_or(state IS DISTINCT FROM want) OR COUNT(*) FILTER (WHERE want = 'active') > 1"
        ' ORDER BY person_id', {'today': today_str}
    ).fetchall()
    for p in people:
        counts = _sync_person_status(conn, p['person_id'], today_str)
        totals['activated'] += counts['activated']
        totals['completed'] += counts['completed']
    return totals


if __name__ == '__main__':
    init_db()
    app.run(host='0.0.0.0', port=int(os.environ.get('PORT', 5000)), debug=True)
