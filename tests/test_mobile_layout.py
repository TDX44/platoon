"""Mobile-layout geometry checks — catches the class of bug that only ever
showed up on the user's phone, never in hand-driven Chrome emulation:
a date input wider than the viewport, a mobile/desktop CSS pair that were
both visible at once (duplicated row metadata), and content bleeding past
the screen edge.

This is NOT screenshot/baseline regression testing (see CLAUDE.md) — it
asserts geometric facts (bounding boxes vs. viewport, computed visibility)
that are true of a correct layout and false of every bug above, so it does
not rot the way a pixel baseline does.

The app requires Clerk auth, so a plain browser load renders nothing. This
drives the SPA the same way a signed-in browser does: it starts a real
server, loads '/', stubs `api()` with a fixture unit tree, then calls the
app's own entry points — `loadHome()`, `selectUnit()`, `openDirectory()`,
`openUnits()`, `openSettings()`, `openBillingPage()`, `openSoldierPage()`, `startFormation()`,
`showCreateUnitScreen()` — rather than hand-building the DOM. server.py is
not touched or weakened.

Run with: python tests/test_mobile_layout.py
Requires Playwright + a chromium browser (dev-only, not in requirements.txt):
    pip install playwright && playwright install chromium
Without those installed this prints a loud SKIPPED line and exits 0 — the
skip is deliberately not the word "ok", because this test spent the whole
unit-tree rewrite silently skipping while it was broken.
"""
import os
import socket
import sys
import threading
import time
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dbharness  # noqa: E402
_schema = dbharness.setup()

# A skip is not a pass. Anything that greps this file's output for "ok" must
# not be fooled by a run in which nothing was measured.
SKIP_PREFIX = 'SKIPPED (not ok): '
SKIP_SUFFIX = ' — layout checks did NOT run'

try:
    from playwright.sync_api import Error as PlaywrightError
    from playwright.sync_api import sync_playwright
except ImportError:
    print(SKIP_PREFIX + 'playwright not installed' + SKIP_SUFFIX)
    sys.exit(0)

import server  # noqa: E402  (must follow the DATA_DIR override)

# The app answers on the unit's clock (server.app_today()), so the tests
# must ask the same question. Using date.today() here made CI fail on its
# UTC runner every evening between 1900 and midnight Central.
TODAY = date.fromisoformat(server.app_today())
APP_TZ = server.app_timezone()


def day(offset):
    return (TODAY + timedelta(days=offset)).isoformat()


LONG_NOTE = 'Attending Advanced Individual Readiness and Combatives Recertification Course, extended stay pending follow-on orders'

# ─── The unit tree ───
# Company → two platoons → a squad → a team, which is the shape every screen
# below has to survive: four levels of indentation on the Units page, a
# three-row org chart on the home screen, and a Unit column in the directory
# (which only appears when the current unit has children).
UNITS_FIXTURE = [
    {'id': 1, 'parent_id': None, 'kind': 'company', 'name': 'Headhunter Company',
     'slug': 'headhunter-company', 'count': 0, 'logo': None},
    {'id': 2, 'parent_id': 1, 'kind': 'platoon', 'name': '1st Platoon',
     'slug': '1st-platoon', 'count': 2, 'logo': None},
    {'id': 3, 'parent_id': 1, 'kind': 'platoon', 'name': '2nd Platoon',
     'slug': '2nd-platoon', 'count': 3, 'logo': None},
    {'id': 4, 'parent_id': 3, 'kind': 'squad', 'name': 'Alpha Squad',
     'slug': 'alpha-squad', 'count': 2, 'logo': None},
    {'id': 5, 'parent_id': 4, 'kind': 'team', 'name': 'Team Bravo (Weapons)',
     'slug': 'team-bravo', 'count': 1, 'logo': None},
]
ROOT_UNIT_ID = 1

# A company with nine platoons abreast: the org chart's columns are 198px
# minimum, so this is ~1800px of chart inside a 320px screen. The chart is a
# deliberate overflow-x:auto box, so the *page* must still not scroll.
WIDE_UNITS_FIXTURE = [dict(UNITS_FIXTURE[0])] + [
    {'id': 100 + i, 'parent_id': 1, 'kind': 'platoon',
     'name': f'{i}th Platoon (Forward Support)', 'slug': f'p{i}', 'count': 11, 'logo': None}
    for i in range(1, 10)
]
# The wide organization also carries today's accountability, as GET /api/units
# does, so the cards are measured with their "present" line and badge.
for _u in WIDE_UNITS_FIXTURE:
    _u.update(present=_u['count'] - 3 if _u['count'] else 0, unaccounted=2 if _u['count'] else 0)

# One person per status the roster renders, plus one carrying a future
# scheduled_events entry, plus long-content stress (long notes, long last name).
# Shape matches what index.html's load() builds (personnel = data.map(...));
# ROSTER_FIXTURE below turns the same people back into what the API returns.
PERSONNEL_FIXTURE = [
    {'id': 1, 'unit_id': 2, 'rank': 'SPC', 'last': 'Testperson-Featherstonehaugh', 'first': 'Wanda',
     'status': 'tdy', 'notes': LONG_NOTE, 'from': day(-1), 'to': day(6),
     'present_date': '', 'scheduled_events': []},
    {'id': 2, 'unit_id': 2, 'rank': 'SGT', 'last': 'Fixtureton', 'first': 'Ray',
     'status': 'present', 'notes': '', 'from': '', 'to': '',
     'present_date': TODAY.isoformat(), 'scheduled_events': []},
    {'id': 3, 'unit_id': 3, 'rank': 'PFC', 'last': 'Placeholder', 'first': 'Nia',
     'status': 'present', 'notes': '', 'from': '', 'to': '',
     'present_date': '', 'scheduled_events': []},
    {'id': 4, 'unit_id': 3, 'rank': 'CPL', 'last': 'Sampleford', 'first': 'Kai',
     'status': 'leave', 'notes': 'Block leave', 'from': day(2), 'to': day(10),
     'present_date': '', 'scheduled_events': []},
    {'id': 5, 'unit_id': 3, 'rank': 'SPC', 'last': 'Dummyval', 'first': 'Theo',
     'status': 'pass', 'notes': '', 'from': day(0), 'to': day(1),
     'present_date': '', 'scheduled_events': []},
    {'id': 6, 'unit_id': 4, 'rank': 'SSG', 'last': 'Exampleson', 'first': 'Priya',
     'status': 'other', 'notes': 'Staff Duty Recovery', 'from': day(-1), 'to': day(0),
     'present_date': '', 'scheduled_events': []},
    {'id': 7, 'unit_id': 4, 'rank': 'SGT', 'last': 'Mockridge', 'first': 'Dev',
     'status': 'ftr', 'notes': '', 'from': day(-3), 'to': day(-1),
     'present_date': '', 'scheduled_events': []},
    {'id': 9, 'unit_id': 5, 'rank': 'SPC', 'last': 'Placeholderman', 'first': 'Ola',
     'status': 'present', 'notes': '', 'from': '', 'to': '',
     'present_date': TODAY.isoformat(),
     'scheduled_events': [{'id': 99, 'person_id': 9, 'unit_id': 5, 'status': 'tdy',
                            'from_date': day(14), 'to_date': day(22),
                            'notes': 'IO - Dothan, AL', 'location': '', 'state': 'scheduled'}]},
]

# What GET /api/personnel returns — the same people, backend field names.
ROSTER_FIXTURE = [
    {'id': p['id'], 'unit_id': p['unit_id'], 'rank': p['rank'], 'last': p['last'], 'first': p['first'],
     'status': p['status'], 'notes': p['notes'], 'from_date': p['from'], 'to_date': p['to'],
     'present_date': p['present_date'], 'scheduled_events': p['scheduled_events']}
    for p in PERSONNEL_FIXTURE
]


def _next_absence(p):
    if not p['scheduled_events']:
        return None
    e = p['scheduled_events'][0]
    return {'status': e['status'], 'from_date': e['from_date'], 'to_date': e['to_date']}


# What GET /api/directory returns — same fixture, backend field names.
DIRECTORY_FIXTURE = [
    {'id': p['id'], 'unit_id': p['unit_id'], 'rank': p['rank'], 'last': p['last'], 'first': p['first'],
     'status': p['status'], 'from_date': p['from'], 'to_date': p['to'], 'notes': p['notes'],
     'dod_id': '1234567890', 'dob': None, 'mos': '35F', 'section': 'S2', 'phone': '',
     'next_absence': _next_absence(p)}
    for p in PERSONNEL_FIXTURE
]

# What GET /api/checks and GET /api/checks/<id> return: one open full
# accountability check on the company, every result and a long note, so the
# rows, the banner and the mark sheet are measured with real content.
_UNIT_NAMES = {u['id']: u['name'] for u in UNITS_FIXTURE}
_RESULTS = ['pending', 'accounted', 'help', 'unreached', 'pending', 'accounted', 'pending', 'pending']
CHECK_SUMMARY = {
    'id': 7, 'unit_id': ROOT_UNIT_ID, 'unit_name': 'Headhunter Company',
    'title': 'Holiday block leave check-in (severe weather recall)', 'started_by': 'jsmith-long-username',
    'started_at': f'{TODAY.isoformat()} 14:00:00', 'closed_by': '', 'closed_at': '', 'open': True,
    'counts': {'total': 8, 'accounted': 2, 'help': 1, 'unreached': 1, 'pending': 4},
    'can_close': True, 'can_delete': True,
}
CHECKS_FIXTURE = {'open': [CHECK_SUMMARY], 'history': []}
CHECK_FIXTURE = {
    'check': CHECK_SUMMARY, 'partial': True,
    'report': 'FULL ACCOUNTABILITY\nHeadhunter Company - Holiday block leave\n' + LONG_NOTE,
    'entries': [
        {'person_id': p['id'], 'unit_id': p['unit_id'], 'unit_name': _UNIT_NAMES[p['unit_id']],
         'rank': p['rank'], 'last': p['last'], 'first': p['first'], 'status': p['status'],
         'from_date': p['from'], 'to_date': p['to'], 'detail': p['notes'],
         'result': r, 'method': 'phone' if r in ('accounted', 'help') else '',
         'note': LONG_NOTE[:200] if r in ('help', 'unreached') else '',
         'marked_by': 'jsmith-long-username' if r != 'pending' else '',
         'marked_at': f'{TODAY.isoformat()} 14:05:00' if r != 'pending' else '',
         'present_today': p['status'] == 'present' and p['present_date'] == TODAY.isoformat()}
        for p, r in zip(PERSONNEL_FIXTURE, _RESULTS)
    ],
}

# What GET /api/availability returns, built from the same people.
AVAILABILITY_FIXTURE = {
    'unit': ROOT_UNIT_ID, 'date': day(3), 'to': day(9), 'span': 7,
    'available': [{'id': p['id'], 'rank': p['rank'], 'last': p['last'], 'first': p['first']}
                  for p in PERSONNEL_FIXTURE if p['status'] == 'present'],
    'unavailable': [{'id': p['id'], 'rank': p['rank'], 'last': p['last'], 'first': p['first'],
                     'status': p['status'], 'from_date': p['from'], 'to_date': p['to'],
                     'notes': p['notes'], 'location': '',
                     'days': [day(3), day(4)], 'whole_range': False}
                    for p in PERSONNEL_FIXTURE
                    if p['status'] in ('tdy', 'leave', 'pass', 'other', 'ftr')],
}

# The signed-in user: an owner at the root, so every Units-page control and the
# owner-only Organization settings row are on screen to be measured.
USER_FIXTURE = {
    'id': 1, 'username': 'ada.fixture', 'email': 'ada@example.invalid',
    'full_name': 'SFC Ada Fixtureton-Placeholder', 'unit_id': ROOT_UNIT_ID,
    'unit_name': 'Headhunter Company', 'unit_slug': 'headhunter-company',
    'role': 'owner', 'root_id': ROOT_UNIT_ID, 'timezone': APP_TZ,
    'needs_unit': False, 'invited_by': '',
    # Also the operator of the instance, so the Admin menu item, the Settings
    # row and the /admin screen itself are all on screen to be measured.
    'platform_admin': True,
    # Two days left in the trial, with the extension still available, so the
    # banner is at its longest: the countdown plus two links.
    'billing': {'state': 'TRIAL', 'reason': None, 'days_left': 2,
                'trial_ends_at': TODAY.isoformat() + 'T12:00:00+00:00',
                'grace_ends_at': TODAY.isoformat() + 'T12:00:00+00:00',
                'extension_available': True, 'subscribed': False, 'cancel_at_period_end': False,
                'current_period_end': None, 'portal_available': False,
                'prices': [{'lookup_key': 'platoon_leader_monthly', 'amount': 299, 'interval': 'month', 'currency': 'usd'},
                           {'lookup_key': 'platoon_leader_annual', 'amount': 1999, 'interval': 'year', 'currency': 'usd'}]},
}

# What GET /api/admin/overview returns. Deliberately wide content — long
# organization names, long owner emails, fourteen columns — because the admin
# tables are the widest thing the app draws on a 320px phone. It carries the
# revenue, watchlist and per-org billing blocks too: without them those
# sections render empty and this test measures nothing.
ADMIN_FIXTURE = {
    'generated_at': TODAY.isoformat() + ' 06:30:00',
    'totals': {'organizations': 3, 'unit_count': 1284, 'personnel_count': 9876,
               'user_count': 142, 'unattached_users': 37, 'pending_invites': 6,
               'database_bytes': 86423219,
               'billing_trial': 12, 'billing_grace': 3, 'billing_locked': 4,
               'billing_active': 118, 'billing_comped': 5},
    'organizations': [
        {'org_id': 1, 'org_name': 'Headhunter Company (Forward Support Battalion)',
         'org_slug': 'headhunter-company', 'org_kind': 'company',
         'created_stamp': '2026-01-02 03:04:05', 'unit_count': 5, 'personnel_count': 42,
         'user_count': 7, 'owner_emails': 'ada.fixtureton-placeholder@example.invalid',
         'pending_invites': 2, 'has_logo': True, 'org_timezone': 'America/Chicago',
         'last_activity': TODAY.isoformat() + ' 06:00:00', 'audit_7d': 173,
         'billing': {'billing_trial': 10, 'billing_grace': 2, 'billing_locked': 3,
                     'billing_active': 115, 'billing_comped': 4}},
        {'org_id': 2, 'org_name': 'Second Placeholder Battalion', 'org_slug': 'second-placeholder',
         'org_kind': 'company', 'created_stamp': '2026-02-02 03:04:05', 'unit_count': 2,
         'personnel_count': 8, 'user_count': 1, 'owner_emails': None, 'pending_invites': 0,
         'has_logo': False, 'last_activity': None, 'audit_7d': 0,
         'org_timezone': None,
         'billing': {'billing_trial': 2, 'billing_grace': 1, 'billing_locked': 1,
                     'billing_active': 3, 'billing_comped': 1}},
    ],
    'revenue': {'mrr_cents': 3652100, 'arr_cents': 43825200, 'currency': 'usd',
                'prices_available': True,
                'plans': [{'lookup_key': 'platoon_leader_monthly', 'subscribers': 104,
                           'amount': 299, 'interval': 'month'},
                          {'lookup_key': 'platoon_leader_annual', 'subscribers': 14,
                           'amount': 1999, 'interval': 'year'}]},
    'watchlist': {
        'past_due': ['ada.fixtureton-placeholder@example.invalid'],
        'locked': ['brand.new.signup@example.invalid', 'another.long.placeholder@example.invalid'],
        'trial_ending': ['third.placeholder.address@example.invalid'],
        'cancelling': [],
    },
    'recent_users': [
        {'user_id': 9, 'email': 'brand.new.signup@example.invalid', 'full_name': 'PFC Brand Newsignup',
         'role': 'leader', 'org_name': None, 'signed_in': True,
         'billing_state': 'TRIAL', 'billing_mode': 'default'},
        {'user_id': 8, 'email': 'ada.fixtureton-placeholder@example.invalid',
         'full_name': 'SFC Ada Fixtureton-Placeholder', 'role': 'owner',
         'org_name': 'Headhunter Company (Forward Support Battalion)', 'signed_in': True,
         'billing_state': 'COMPED', 'billing_mode': 'comped'},
    ],
}

# Leader chips on the Units page, one of them on a deep unit.
# GET /api/users is the whole organization, each row saying whether the
# caller may change it. The one read-only row is a stranger unit's leader.
USERS_FIXTURE = [
    {**USER_FIXTURE, 'editable': True},
    {'id': 2, 'username': 'ray.leader', 'email': 'ray@example.invalid',
     'full_name': 'SSG Ray Fixtureton', 'unit_id': 3, 'unit_name': '2nd Platoon',
     'unit_slug': '2nd-platoon', 'role': 'leader', 'root_id': ROOT_UNIT_ID,
     'timezone': APP_TZ, 'needs_unit': False, 'editable': True},
    {'id': 3, 'username': 'nia.leader', 'email': 'nia@example.invalid',
     'full_name': 'SGT Nia Placeholder-Sampleford', 'unit_id': 4, 'unit_name': 'Alpha Squad',
     'unit_slug': 'alpha-squad', 'role': 'leader', 'root_id': ROOT_UNIT_ID,
     'timezone': APP_TZ, 'needs_unit': False, 'editable': False},
]

# Invite chips: one long label with a Copy/Revoke pair, one owner invite.
INVITES_FIXTURE = [
    {'token': 'a' * 32, 'label': 'Incoming platoon sergeant, reports 15th',
     'unit_id': 2, 'unit_name': '1st Platoon', 'role': 'leader',
     'created_by': 'SFC Ada Fixtureton-Placeholder',
     'expires_at': day(5) + ' 09:00:00', 'status': 'pending'},
    {'token': 'b' * 32, 'label': 'Company XO', 'unit_id': ROOT_UNIT_ID,
     'unit_name': 'Headhunter Company', 'role': 'owner', 'created_by': 'SFC Ada Fixtureton-Placeholder',
     'expires_at': day(1) + ' 09:00:00', 'status': 'pending'},
]

# What GET /api/billing/details adds for a subscribed account: a card and two
# invoices, so the Billing page's history table is on screen to be measured.
BILLING_DETAILS_FIXTURE = {
    'plan': {'lookup_key': 'platoon_leader_annual', 'amount': 1999, 'interval': 'year', 'currency': 'usd'},
    'card': {'brand': 'mastercard', 'last4': '4444', 'exp_month': 12, 'exp_year': 2029},
    'invoices': [
        {'id': 'in_1', 'number': 'A-1', 'created': TODAY.isoformat() + 'T12:00:00+00:00',
         'period_start': TODAY.isoformat() + 'T12:00:00+00:00', 'period_end': day(365) + 'T12:00:00+00:00',
         'status': 'paid', 'amount': 1999, 'currency': 'usd',
         'url': 'https://invoice.stripe.com/i/1', 'pdf': 'https://pay.stripe.com/invoice/1/pdf'},
        {'id': 'in_0', 'number': 'A-0', 'created': day(-30) + 'T12:00:00+00:00',
         'period_start': day(-30) + 'T12:00:00+00:00', 'period_end': TODAY.isoformat() + 'T12:00:00+00:00',
         'status': 'uncollectible', 'amount': 299, 'currency': 'usd', 'url': None, 'pdf': None},
    ],
    'stripe_error': False,
}

SETTINGS_FIXTURE = {
    'unit_name': 'Headhunter Company', 'kind': 'company',
    'tdy_schools': ['Air Assault', 'Combatives Level 1', 'Ranger'],
    'tdy_locations': ['Fort Example', 'Dothan, AL'],
    'timezone': APP_TZ,
}

PROFILE_FIXTURE = {'dod_id': '1234567890', 'mos': '35F', 'section': 'S2', 'phone': ''}

WIDTHS = [320, 390, 1280]
# The admin dashboard's totals strip reflows continuously, and a tile only
# clips at the width where its longest label stops fitting -- so that one
# screen is swept rather than sampled.
ADMIN_SWEEP_WIDTHS = [320, 360, 420, 560, 768, 900, 1024, 1100, 1280, 1400]
# ponytail: honest current floor for everything, not an aspirational one --
# row-menu triggers, section headers and the bottom nav are 34px+, and 28px
# leaves rendering slack. The two buttons tapped for every soldier every
# morning (the mark-present tick and Set Status) are held to the real 44px
# touch minimum by THUMB_BUTTONS below.
MIN_TAP_TARGET_PX = 28
THUMB_TARGET_PX = 44
THUMB_BUTTONS = '#personnelBody .dash-btn-check, #personnelBody .dash-btn-setstatus'

ROSTER_BUTTONS = '#personnelBody button, .dash-header-actions button, .dash-bottomnav button'
HOME_CARDS = '#unitCards .unit-card'


def free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(('127.0.0.1', 0))
    port = s.getsockname()[1]
    s.close()
    return port


def start_server():
    """Real HTTP server (a browser needs one — app.test_client() cannot serve
    a page for Playwright to load), started and torn down cleanly."""
    import logging
    from werkzeug.serving import make_server
    logging.getLogger('werkzeug').setLevel(logging.ERROR)
    port = free_port()
    httpd = make_server('127.0.0.1', port, server.app)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    for _ in range(100):
        try:
            with socket.create_connection(('127.0.0.1', port), timeout=0.2):
                return httpd, thread, port
        except OSError:
            time.sleep(0.05)
    raise RuntimeError('server did not start')


def stop_server(httpd, thread):
    httpd.shutdown()
    thread.join(timeout=5)


# Stub the one thing a signed-out browser cannot have — the API — and then let
# the app drive itself. `window.__units` is what GET /units answers, so the
# wide-organization pass is a change of fixture, not a change of code path.
INIT_JS = """
async (fixture) => {
  window.__fixture = fixture;
  window.__units = fixture.units;
  // The real one, kept: check_402_shows_the_pricing_screen() puts it back for
  // a single call so the 402 branch runs against a stubbed fetch.
  window.__realApi = window.api;
  window.api = async (method, path) => {
    const p = String(path).split('?')[0];
    if (p === '/units') return window.__units;
    if (p === '/personnel') return fixture.roster;
    if (p === '/settings') return fixture.settings;
    if (p === '/directory') return fixture.directory;
    if (p === '/availability') return fixture.availability;
    if (p === '/checks') return fixture.checks;
    if (/^\\/checks\\/\\d+$/.test(p)) return fixture.check;
    if (p === '/users') return fixture.users;
    if (p === '/invites') return fixture.invites;
    if (p === '/me') return fixture.user;
    if (p === '/admin/overview') return fixture.admin;
    if (p === '/billing/extend') return { billing: fixture.user.billing };
    if (p === '/billing/details') return window.__billingDetails
      || { billing: fixture.user.billing, plan: null, card: null, invoices: [], stripe_error: false };
    if (p === '/billing/checkout' || p === '/billing/portal') return null;
    if (/^\\/personnel\\/\\d+\\/profile$/.test(p)) return fixture.profile;
    return [];
  };
  // initApp() is still racing us towards Clerk, which a test box cannot
  // reach. Whatever it concludes, it must not blank the screen we draw here.
  // Keep the real one reachable: signing out is a behaviour this file
  // checks, even though the stub is what stops initApp() blanking the
  // screen mid-render.
  window.__realShowLoginScreen = showLoginScreen;
  showLoginScreen = () => {};
  currentUser = fixture.user;
  await loadHome();
}
"""

SHOW_HOME_JS = """
async (units) => { window.__units = units; await loadHome(); }
"""

# selectUnit() is the real "open this unit" path (route push, logo, sidebar
# identity, then load()). It does not return load()'s promise, so the second
# await is what makes the render deterministic rather than timing-dependent.
ENTER_UNIT_JS = """
async (unitId) => {
  window.__units = window.__fixture.units;
  await loadUnits();
  selectUnit(unitById(unitId));
  await load();
}
"""


def overflowing_elements(page):
    """Elements whose right edge extends past the viewport (1px slack).

    Skips anything inside a deliberate horizontal-scroll container
    (overflow-x: auto/scroll, e.g. the desktop directory table and the home
    screen's org chart) — that content is meant to scroll within its own box,
    not bleed past the screen the way the real bugs did.
    """
    return page.evaluate("""
    () => {
      const vw = window.innerWidth;
      const bad = [];
      const inScrollContainer = (el) => {
        for (let a = el.parentElement; a; a = a.parentElement) {
          const ox = getComputedStyle(a).overflowX;
          if (ox === 'auto' || ox === 'scroll') return true;
        }
        return false;
      };
      document.querySelectorAll('body *').forEach(el => {
        const r = el.getBoundingClientRect();
        if (r.width === 0 && r.height === 0) return;
        if (r.right > vw + 1 && !inScrollContainer(el)) {
          const cls = (el.className && typeof el.className === 'string')
            ? '.' + el.className.trim().split(/\\s+/).join('.') : '';
          bad.push((el.id ? '#' + el.id : '') + cls || el.tagName);
        }
      });
      return bad;
    }
    """)


def check_no_horizontal_overflow(page, width, view_label):
    scroll_w, inner_w = page.evaluate('[document.documentElement.scrollWidth, window.innerWidth]')
    assert scroll_w <= inner_w + 1, (
        f'{view_label} @ {width}px: page scrolls horizontally '
        f'(scrollWidth={scroll_w} > innerWidth={inner_w})'
    )
    bad = overflowing_elements(page)
    assert not bad, f'{view_label} @ {width}px: element(s) overflow the viewport: {bad}'


def check_fits_width(page, width, selector, view_label):
    """A panel wider than the screen that is also centred overflows to the
    *left*, where neither scrollWidth nor a right-edge test can see it."""
    bad = page.evaluate("""
    (sel) => {
      const vw = window.innerWidth;
      const out = [];
      document.querySelectorAll(sel).forEach(el => {
        const r = el.getBoundingClientRect();
        if (r.width === 0 && r.height === 0) return;
        if (r.width > vw + 1 || r.left < -1 || r.right > vw + 1) {
          out.push(sel + ' left=' + Math.round(r.left) + ' width=' + Math.round(r.width));
        }
      });
      if (!out.length && !document.querySelector(sel)) out.push(sel + ' is not on screen');
      return out;
    }
    """, selector)
    assert not bad, f'{view_label} @ {width}px: panel does not fit the viewport: {bad}'


def check_nothing_clips_inside(page, width, selector, view_label):
    """Content that runs out past the box it is drawn in.

    The totals tiles are the case that bit: "ORGANIZATIONS" is one long word,
    and in a narrow tile it ran out under the tile's own border instead of
    wrapping. scrollWidth against clientWidth sees exactly that, whether the
    box hides the overflow or lets it bleed."""
    bad = page.evaluate("""
    (sel) => {
      const out = [];
      document.querySelectorAll(sel).forEach(box => {
        const r = box.getBoundingClientRect();
        if (r.width === 0 && r.height === 0) return;
        if (box.scrollWidth > box.clientWidth + 1) {
          out.push((box.className || box.tagName) + ' content ' + box.scrollWidth
                   + ' > box ' + box.clientWidth + ' "' + box.innerText.trim().slice(0, 20) + '"');
        }
      });
      return out;
    }
    """, selector)
    assert not bad, f'{view_label} @ {width}px: content clipped by its own box: {bad}'


def check_no_duplicate_meta(page, width):
    """The real bug: a base rule after its media query left both the desktop
    .dash-row-meta and the phone lines visible together, so every row showed
    its status twice."""
    results = page.evaluate("""
    () => Array.from(document.querySelectorAll('.dash-row')).map(row => {
      const meta = row.querySelector('.dash-row-meta');
      const mobile = row.querySelector('.dash-row-mobileline');
      const visible = el => !!el && getComputedStyle(el).display !== 'none';
      return { meta: visible(meta), mobile: visible(mobile) };
    })
    """)
    assert results, f'no .dash-row elements found @ {width}px — fixture or render() is broken'
    for i, r in enumerate(results):
        assert not (r['meta'] and r['mobile']), (
            f'.dash-row[{i}] @ {width}px: .dash-row-meta and .dash-row-mobileline '
            f'are both visible — the status shows twice'
        )


def check_roster_header_and_dates(page, width):
    """A phone's roster header: Filters and More on the unit name's row, never a
    row of their own; an absence's dates on the status pill's line, uncut."""
    if width > 900:
        return
    r = page.evaluate("""
    () => {
      const box = s => document.querySelector(s).getBoundingClientRect();
      const title = box('.dash-header-title'), filter = box('#dashFiltersDetails > summary'),
            more = box('#dashMore > summary'), formation = box('#formationBtn'), metrics = box('#dashMetrics');
      const cut = [...document.querySelectorAll('.dash-row-mobileline')].filter(l => {
        const pill = l.querySelector('.dash-pill').getBoundingClientRect(), line = l.getBoundingClientRect();
        return [...l.children].some(c => c.offsetWidth && !c.classList.contains('dash-row-note') && (
          c.getBoundingClientRect().right > line.right + 1
          || Math.abs((c.getBoundingClientRect().top + c.getBoundingClientRect().bottom) / 2 - (pill.top + pill.bottom) / 2) > 3));
      }).map(l => l.textContent);
      return { row1: filter.top < title.bottom && more.top < title.bottom && filter.left >= title.right - 1,
               order: more.bottom <= formation.top + 1 && formation.bottom <= metrics.top + 1,
               tap: Math.min(filter.width, filter.height), cut,
               undated: [...document.querySelectorAll('.dash-row-mobileline:has(.p-sched)')]
                 .filter(l => !/\\d/.test((l.querySelector('.dash-row-dates') || {}).textContent || '')).map(l => l.textContent),
               sched: document.querySelectorAll('.dash-row-mobileline .p-sched').length };
    }
    """)
    # The dates never go in the note, the one part of the line that may be cut.
    assert r['sched'] and not r['undated'], f'@ {width}px: a scheduled absence without its dates: {r}'
    assert r['row1'] and r['order'], f'roster header @ {width}px: Filters/More left the title row: {r}'
    assert r['tap'] >= THUMB_TARGET_PX, f'filter button @ {width}px: {r["tap"]}px'
    assert not r['cut'], f'@ {width}px: status and dates are not on one uncut line: {r["cut"]}'


def check_rows_are_one_height(page, width):
    """Every row inside a section must be exactly the same height — that is what
    stopped the list jittering when a long location wrapped.

    Sections differ from each other on purpose and are checked separately:
    Present for Duty carries no location or dates so it has no detail line,
    and Unaccounted is a single line: name, Set status and the tick."""
    groups = page.evaluate("""
    () => {
      const g = {};
      document.querySelectorAll('.dash-section').forEach(s => {
        const title = s.querySelector('.dash-section-title').textContent;
        const hs = Array.from(s.querySelectorAll('.dash-row'))
                        .map(r => Math.round(r.getBoundingClientRect().height));
        if (hs.length) g[title] = hs;
      });
      return g;
    }
    """)
    assert groups, f'no sections rendered @ {width}px — fixture or render() is broken'
    for title, heights in groups.items():
        distinct = sorted(set(heights))
        assert len(distinct) == 1, (
            f'"{title}" rows @ {width}px are not a single height: {distinct}'
        )


def check_needs_rows_one_line(page, width):
    """An Unaccounted row is one line: its buttons sit beside the name, not
    on a second line under it."""
    bad = page.evaluate("""
    () => Array.from(document.querySelectorAll('.dash-row-needs')).flatMap(row => {
      const name = row.querySelector('.dash-row-name').getBoundingClientRect();
      const act = row.querySelector('.dash-row-actions').getBoundingClientRect();
      return act.top >= name.bottom ? [row.innerText.trim().split('\\n')[0]] : [];
    })
    """)
    assert not bad, f'Unaccounted rows @ {width}px wrap onto a second line: {bad}'


def check_modal_controls_fit(page, width):
    page.evaluate('openTdyLeave(0)')
    bad = page.evaluate("""
    () => {
      const vw = window.innerWidth;
      const modal = document.querySelector('#tdyLeaveModal.active');
      if (!modal) return ['modal did not open'];
      const bad = [];
      modal.querySelectorAll('input, select, button').forEach(el => {
        const r = el.getBoundingClientRect();
        if (r.width === 0 && r.height === 0) return;
        if (r.right > vw + 1) {
          bad.push((el.id ? '#' + el.id : el.tagName) + ' right=' + Math.round(r.right) + ' vw=' + vw);
        }
      });
      return bad;
    }
    """)
    page.evaluate('closeTdyLeaveModal()')
    assert not bad, f'TDY/Leave modal @ {width}px: control(s) wider than viewport: {bad}'


def check_tap_targets(page, width, selector, view_label, min_px=MIN_TAP_TARGET_PX):
    bad = page.evaluate("""
    ([sel, min]) => {
      const bad = [];
      document.querySelectorAll(sel).forEach(el => {
        const r = el.getBoundingClientRect();
        if (r.width === 0 && r.height === 0) return;  // not visible
        if (r.height < min) {
          bad.push((el.id ? '#' + el.id : el.className || el.tagName) + ' height=' + r.height.toFixed(1));
        }
      });
      return bad;
    }
    """, [selector, min_px])
    assert not bad, f'{view_label} @ {width}px: control(s) under {min_px}px tall: {bad}'


def check_full_accountability(page, width):
    """The 100% check: rows, chips, actions and the mark sheet on a phone."""
    page.evaluate('openFullAcc()')
    page.wait_for_timeout(100)
    assert page.evaluate("document.querySelectorAll('#fullAccView .fa-row').length >= 4"), (
        f'full accountability @ {width}px: the check did not render — fixture is stale')
    page.evaluate("fullAccSetFilter('all')")
    check_no_horizontal_overflow(page, width, 'full accountability')
    check_nothing_clips_inside(page, width, '#fullAccView .fa-card', 'full accountability cards')
    if width < 900:
        check_tap_targets(page, width, '#fullAccView button, #fullAccView input', 'full accountability')
    page.evaluate('fullAccOpenMark(3)')
    bad = page.evaluate("""
    () => {
      const vw = window.innerWidth;
      const modal = document.querySelector('#fullAccMarkModal.active');
      if (!modal) return ['mark sheet did not open'];
      const bad = [];
      modal.querySelectorAll('textarea, button').forEach(el => {
        const r = el.getBoundingClientRect();
        if (r.width === 0 && r.height === 0) return;
        if (r.right > vw + 1) bad.push((el.id || el.textContent) + ' right=' + Math.round(r.right));
        if (el.tagName === 'BUTTON' && r.height < 44) bad.push((el.id || el.textContent) + ' height=' + r.height);
      });
      return bad;
    }
    """)
    page.evaluate('closeFullAccMark()')
    assert not bad, f'full accountability mark sheet @ {width}px: {bad}'
    page.evaluate('closeFullAccPage()')


def check_formation_fits(page, width, height, label):
    """Formation mode is used one-handed in front of the platoon: every button
    must be fully on screen without scrolling, including the five stacked
    reason buttons, which are the tallest thing the app draws."""
    bad = page.evaluate("""
    () => {
      const o = document.getElementById('formationOverlay');
      if (!o || !o.innerText.trim()) return ['formation overlay is empty'];
      const bad = [];
      o.querySelectorAll('button').forEach(el => {
        const r = el.getBoundingClientRect();
        if (r.width === 0 && r.height === 0) return;
        if (r.bottom > window.innerHeight + 1 || r.right > window.innerWidth + 1 || r.top < -1) {
          bad.push((el.className || el.tagName) + ' "' + el.innerText.trim().slice(0, 14) + '"');
        }
      });
      if (o.scrollHeight > o.clientHeight + 1) bad.push('overlay scrolls: ' + o.scrollHeight + ' > ' + o.clientHeight);
      return bad;
    }
    """)
    assert not bad, f'formation mode ({label}) @ {width}x{height}: off-screen or clipped: {bad}'


def check_home(page, width, units, label):
    """The home screen is the whole org chart. The chart scrolls inside itself
    on purpose; the page it sits on must not, at any width, however wide the
    organization gets."""
    page.evaluate(SHOW_HOME_JS, units)
    cards = page.evaluate("document.querySelectorAll('%s').length" % HOME_CARDS)
    assert cards, f'{label} @ {width}px: the org chart drew no unit cards'
    check_no_horizontal_overflow(page, width, label)
    if width < 900:
        check_tap_targets(page, width, HOME_CARDS, label)


BILLING_LINKS = '#billingBanner .billing-banner-link'
PRICING_BUTTONS = '#billingScreen .pricing-btn, #billingScreen .billing-banner-link, #billingScreen .dash-btn'
BILLING_PAGE_BUTTONS = '#settingsView .billing-page button, #settingsView .billing-page a'
TOPBAR_CONTROLS = '#appTopbar button, #globalSearch, #userMenu [role="menuitem"], #globalSearchResults .topbar-result'


def check_billing(page, width):
    """The trial banner sits above every signed-in screen; the pricing screen
    is a locked account's one full-screen panel. None of it may overflow, and
    every control on it is a real tap target. (The Billing page proper is a
    settings section, checked inside a unit by check_billing_page.)"""
    assert page.evaluate("!!document.querySelector('#billingBanner .billing-banner')"), (
        f'billing @ {width}px: the trial banner did not render on the home screen')
    check_no_horizontal_overflow(page, width, 'home + billing banner')
    if width < 900:
        check_tap_targets(page, width, BILLING_LINKS, 'billing banner')
    page.evaluate('showBillingScreen()')
    assert page.evaluate("document.querySelectorAll('#billingScreen .pricing-btn').length") == 2, (
        f'pricing @ {width}px: two purchase buttons expected')
    assert not page.evaluate("!!document.querySelector('#billingBanner .billing-banner')"), (
        'the banner must not sit above the pricing screen')
    check_no_horizontal_overflow(page, width, 'pricing')
    check_fits_width(page, width, '#billingScreen .login-card', 'pricing')
    # A plan card too narrow for its own price does not move the page edge —
    # the amount and the button just run out under the card's border. Only a
    # box-vs-content test sees that, so the responsive column rule is checked
    # here rather than by the overflow sweep above.
    check_nothing_clips_inside(page, width, '#billingScreen .pricing-card', 'plan cards')
    if width < 900:
        check_tap_targets(page, width, PRICING_BUTTONS, 'pricing')
    check_billing_modal_without_storage(page, width)
    page.evaluate(SHOW_HOME_JS, UNITS_FIXTURE)
    assert page.evaluate("document.getElementById('billingScreen').innerHTML") == '', (
        f'pricing @ {width}px: leaving the pricing screen kept its markup (and its #pricingStatus)')
    # From the home screen, so raising the pricing screen is a real change of
    # state rather than something the checks above already left on screen.
    check_402_shows_the_pricing_screen(page, width)
    page.evaluate(SHOW_HOME_JS, UNITS_FIXTURE)


def check_topbar(page, width, screen, slot):
    """The one top bar, in the slot of the screen that is up, with its account
    menu and its search results open in turn. Neither may hang off a phone."""
    assert page.evaluate("document.getElementById('appTopbar').parentElement.id") == slot, (
        f'topbar @ {width}px: not in #{slot} on the {screen} screen')
    check_no_horizontal_overflow(page, width, f'{screen} + top bar')
    page.evaluate('toggleUserMenu()')
    assert page.evaluate("!document.getElementById('userMenu').hidden"), f'topbar @ {width}px: the menu did not open'
    check_fits_width(page, width, '#userMenu', f'{screen} account menu')
    check_no_horizontal_overflow(page, width, f'{screen} account menu')
    admin_shown = page.evaluate("getComputedStyle(document.getElementById('adminMenuItem')).display !== 'none'")
    assert admin_shown, f'topbar @ {width}px: the operator does not see Platform admin'
    if width < 900:
        check_tap_targets(page, width, TOPBAR_CONTROLS, f'{screen} top bar')
    page.evaluate('closeUserMenu()')
    page.fill('#globalSearch', 'pla')
    page.evaluate('onGlobalSearch()')
    assert page.evaluate("document.querySelectorAll('#globalSearchResults .topbar-result').length"), (
        f'search @ {width}px: "pla" found nothing — fixture is stale')
    check_fits_width(page, width, '#globalSearchResults', f'{screen} search results')
    check_no_horizontal_overflow(page, width, f'{screen} search results')
    if width < 900:
        check_tap_targets(page, width, TOPBAR_CONTROLS, f'{screen} search results')
    page.evaluate('closeGlobalSearch(); document.getElementById("globalSearch").blur()')


NAV_VISIBLE_JS = "(sel) => { const el = document.querySelector(sel); return !!el && el.getClientRects().length > 0; }"
SETTINGS_SECTIONS = ('profile', 'preferences', 'general', 'people', 'timezone', 'data')
PERSONAL_SECTIONS = ('profile', 'preferences')


def check_settings(page, width):
    """The grouped index and every section fit, with a visible route back."""
    page.evaluate('openSettings()')
    assert page.evaluate("document.body.classList.contains('settings-mode')"), (
        f'settings @ {width}px: the settings nav did not open')
    assert page.evaluate("settingsSection === 'index' && document.querySelector('#settingsView h2').textContent === 'Settings'"), (
        f'settings @ {width}px: the grouped settings homepage did not render')
    for label in ('Your account', 'This unit', 'Organization', 'Notifications', 'Billing'):
        assert label.lower() in page.locator('#settingsView').inner_text().lower(), f'settings @ {width}px: index has no {label}'
    check_no_horizontal_overflow(page, width, 'settings index')
    check_tap_targets(page, width, '#settingsView .settings-row-nav', 'settings index')
    nav = '#settingsTabs' if width < 900 else '#settingsNav'
    assert not page.evaluate(f"!!document.querySelector('{nav} [data-settings=\"admin\"]')"), (
        f'settings @ {width}px: Platform admin belongs on the account menu, not the settings nav')
    for section in SETTINGS_SECTIONS:
        page.evaluate(f"openSettings(true, '{section}')")
        if width >= 900:
            assert page.evaluate(NAV_VISIBLE_JS, '#mainNav'), f'settings @ {width}px: {section} hid the main nav'
            assert page.evaluate(NAV_VISIBLE_JS, '#settingsNav'), f'settings @ {width}px: {section} has no settings nav'
        on = page.evaluate(f"document.querySelector('{nav} .active').dataset.settings")
        assert on == section, f'settings @ {width}px: {section} open but {on} lit'
        check_no_horizontal_overflow(page, width, f'settings/{section}')
        if width < 900:
            check_tap_targets(page, width, '#settingsTabs .settings-back', f'settings/{section} back link')
    # Access is a real page: every account, grouped by unit, with controls
    # only on the rows the caller may change.
    page.evaluate("(async () => { openSettings(true, 'people'); await loadAccessPage(); })()")
    page.wait_for_selector('#accessUserList .user-row')
    rows = page.evaluate("document.querySelectorAll('#accessUserList .user-row').length")
    assert rows == len(USERS_FIXTURE), f'access @ {width}px: {rows} account rows for {len(USERS_FIXTURE)} accounts'
    edits = page.evaluate("document.querySelectorAll('#accessUserList .access-edit-btn').length")
    assert edits == 2, f'access @ {width}px: {edits} edit buttons, want one per editable row'
    assert page.evaluate("location.pathname.endsWith('/settings/people')"), f'access @ {width}px: wrong URL'
    check_no_horizontal_overflow(page, width, 'settings/people (loaded)')
    check_nothing_clips_inside(page, width, '#accessUserList .user-row', 'access rows')
    if width < 900:
        check_tap_targets(page, width, '#accessUserList .row-icon-btn', 'access row buttons')
    # Personal pages are also on the account menu; opened from there they land
    # in the same settings layout, and the menu marks them too.
    for section in PERSONAL_SECTIONS:
        page.evaluate(f"goToSettings('{section}')")
        assert page.evaluate("document.body.classList.contains('settings-mode')"), (
            f'settings @ {width}px: {section} opened without the settings nav')
        lit = page.evaluate(f"document.querySelector('#userMenu [data-personal=\"{section}\"]').classList.contains('active')")
        assert lit, f'settings @ {width}px: the account menu does not mark {section} as the open page'
        check_no_horizontal_overflow(page, width, f'settings/{section}')
    # A full page of its own still reads as settings.
    page.evaluate('(async () => { openUnits(); await refreshUnitsPage(); })()')
    page.wait_for_timeout(50)
    assert page.evaluate(f"document.querySelector('{nav} .active').dataset.settings") == 'units', (
        f'settings @ {width}px: the Units page does not light Units in the settings nav')
    page.evaluate('closeUnits()')
    assert not page.evaluate("document.body.classList.contains('settings-mode')"), (
        f'settings @ {width}px: closing the last settings page left the settings nav up')


def check_billing_page(page, width):
    """The Billing page, in the trial (plan picker showing) and subscribed
    (card and invoice table showing)."""
    page.evaluate('openBillingPage()')
    page.wait_for_timeout(50)
    assert page.evaluate("document.body.classList.contains('settings-active') && settingsSection === 'billing'"), (
        f'billing page @ {width}px: openBillingPage() did not open the Billing section')
    assert page.evaluate("location.pathname.endsWith('/settings/billing')"), (
        f'billing page @ {width}px: the address bar does not say where the page is')
    assert page.evaluate("!!document.querySelector('#settingsView .billing-grid')"), (
        f'billing page @ {width}px: the plan and payment cards did not render')
    assert page.evaluate("document.querySelectorAll('#settingsView .pricing-btn').length") == 2, (
        f'billing page @ {width}px: a trial account was not offered both plans')
    check_no_horizontal_overflow(page, width, 'billing page (trial)')
    check_nothing_clips_inside(page, width, '#settingsView .pricing-card', 'plan cards (billing page)')
    check_nothing_clips_inside(page, width, '#settingsView .billing-card', 'billing cards (trial)')
    if width < 900:
        check_tap_targets(page, width, BILLING_PAGE_BUTTONS, 'billing page (trial)')
    page.evaluate("""(details) => {
      window.__savedBilling = currentUser.billing;
      currentUser.billing = Object.assign({}, currentUser.billing, {
        state: 'ACTIVE', subscribed: true, portal_available: true, extension_available: false,
        days_left: null, current_period_end: details.invoices[0].period_end, prices: [] });
      window.__billingDetails = Object.assign({ billing: currentUser.billing }, details);
      openBillingPage();
    }""", BILLING_DETAILS_FIXTURE)
    page.wait_for_timeout(50)
    assert page.evaluate("document.querySelectorAll('#settingsView .billing-table tbody tr').length") == 2, (
        f'billing page @ {width}px: the invoice history did not render')
    assert page.evaluate("document.querySelector('#settingsView .billing-pm-line').textContent") == 'Mastercard ending in 4444'
    check_no_horizontal_overflow(page, width, 'billing page (subscribed)')
    check_nothing_clips_inside(page, width, '#settingsView .billing-card', 'billing cards (subscribed)')
    if width < 900:
        check_tap_targets(page, width, BILLING_PAGE_BUTTONS, 'billing page (subscribed)')
    page.evaluate("currentUser.billing = window.__savedBilling; window.__billingDetails = null; closeSettings()")


# api()'s 402 branch is the only thing that turns a mid-session lock into the
# pricing screen, so it is exercised for real: the stub api() steps aside and
# window.fetch answers one call with the 402 body the server sends. A locked
# account must get the screen and nothing else — a toast here would be the
# user's only feedback that every request is now failing.
API_402_JS = """
async () => {
  const stubApi = window.api, realFetch = window.fetch, savedBilling = currentUser.billing;
  const billing = Object.assign({}, savedBilling, {
    state: 'LOCKED', reason: 'trial_expired', days_left: null, extension_available: false,
  });
  window.api = window.__realApi;
  window.fetch = async () => new Response(
    JSON.stringify({ error: 'subscription_required', billing }),
    { status: 402, headers: { 'Content-Type': 'application/json' } });
  try {
    const out = await api('GET', '/personnel');
    const toast = document.getElementById('apiToast');
    return {
      returned: out,
      active: document.body.classList.contains('billing-active'),
      shown: getComputedStyle(document.getElementById('billingScreen')).display,
      buttons: document.querySelectorAll('#billingScreen .pricing-btn').length,
      toasted: !!toast && getComputedStyle(toast).display !== 'none',
    };
  } finally {
    window.api = stubApi;
    window.fetch = realFetch;
    currentUser.billing = savedBilling;
  }
}
"""


def check_402_shows_the_pricing_screen(page, width):
    assert not page.evaluate("document.body.classList.contains('billing-active')"), (
        f'402 @ {width}px: the billing screen was already up, so this proves nothing')
    r = page.evaluate(API_402_JS)
    assert r['active'] and r['shown'] != 'none', (
        f'402 @ {width}px: a locked reply did not raise the pricing screen ({r})')
    assert r['buttons'] == 2, f'402 @ {width}px: two purchase buttons expected, got {r["buttons"]}'
    assert not r['toasted'], f'402 @ {width}px: a locked reply also raised an error toast'
    assert r['returned'] is None, f'402 @ {width}px: api() returned {r["returned"]!r} instead of null'


# Both accessors throw, which is what a private window or a locked-down
# browser does — not the softer case of returning null.
BLOCK_STORAGE_JS = """
() => {
  window.__storage = [Storage.prototype.getItem, Storage.prototype.setItem];
  Storage.prototype.getItem = () => { throw new Error('storage blocked'); };
  Storage.prototype.setItem = () => { throw new Error('storage blocked'); };
  billingModalSeen = null;
}
"""

RESTORE_STORAGE_JS = """
() => {
  Storage.prototype.getItem = window.__storage[0];
  Storage.prototype.setItem = window.__storage[1];
}
"""


def check_billing_modal_without_storage(page, width):
    """The last-days modal marks itself seen in localStorage. With storage
    blocked the mark has nowhere to live, and without the in-page fallback the
    modal re-opens on every route change for the rest of the session."""
    opened = 'document.getElementById(\'confirmModal\').classList.contains(\'active\')'
    page.evaluate(BLOCK_STORAGE_JS)
    try:
        # `void` on purpose: the promise resolves only when the dialog is
        # settled, and awaiting it here would deadlock — settleConfirm() can
        # only be sent from the next evaluate. The modal is opened
        # synchronously before the function's first await, so it is on screen
        # by the time this returns.
        page.evaluate('void maybeShowBillingModal()')
        first = page.evaluate(opened)
        page.evaluate('settleConfirm(false)')
        page.evaluate('void maybeShowBillingModal()')
        second = page.evaluate(opened)
        page.evaluate('settleConfirm(false)')
    finally:
        page.evaluate(RESTORE_STORAGE_JS)
    assert first, (
        f'billing modal @ {width}px: did not open with two days left and storage blocked')
    assert not second, (
        f'billing modal @ {width}px: re-opened the same day with storage blocked')


def check_billing_back(page, width):
    """Browser Back off the Billing page, opened from the roster. It is a
    settings section now and pushes its own history entry, so Back is an
    ordinary popstate onto the roster — which has to come back, not stay
    hidden under a settings page. A real history.back(), not a synthetic
    event, so the entry the page pushed is the one that is popped."""
    page.evaluate('openBillingPage()')
    assert page.evaluate("document.body.classList.contains('settings-active')"), (
        f'billing back @ {width}px: the Billing page did not open over the roster')
    page.evaluate("new Promise(r => { window.addEventListener('popstate', () => setTimeout(r, 0), { once: true }); history.back(); })")
    assert not page.evaluate("document.body.classList.contains('settings-active')"), (
        f'billing back @ {width}px: Back left the Billing page up')
    assert not page.evaluate("document.body.classList.contains('settings-mode')"), (
        f'billing back @ {width}px: Back left the settings nav in place of the main nav')
    assert page.evaluate("getComputedStyle(document.getElementById('personnelBody')).display") != 'none', (
        f'billing back @ {width}px: Back consumed the press without restoring the roster')


def run_checks(page, base_url):
    fixture = {'units': UNITS_FIXTURE, 'roster': ROSTER_FIXTURE, 'directory': DIRECTORY_FIXTURE,
               'availability': AVAILABILITY_FIXTURE, 'users': USERS_FIXTURE,
               'invites': INVITES_FIXTURE, 'settings': SETTINGS_FIXTURE,
               'user': USER_FIXTURE, 'profile': PROFILE_FIXTURE,
               'admin': ADMIN_FIXTURE, 'checks': CHECKS_FIXTURE, 'check': CHECK_FIXTURE}
    for width in WIDTHS:
        page.set_viewport_size({'width': width, 'height': 900})
        page.goto(f'{base_url}/', wait_until='load')
        page.evaluate(INIT_JS, fixture)

        # Home: the org chart, normal tree and a nine-across organization.
        check_home(page, width, UNITS_FIXTURE, 'home')
        check_topbar(page, width, 'home', 'homeTopbarSlot')
        check_home(page, width, WIDE_UNITS_FIXTURE, 'home (wide org)')
        check_billing(page, width)

        page.evaluate(ENTER_UNIT_JS, ROOT_UNIT_ID)

        check_no_horizontal_overflow(page, width, 'accountability')
        check_no_duplicate_meta(page, width)
        if width < 900:
            check_rows_are_one_height(page, width)
            check_roster_header_and_dates(page, width)
            check_needs_rows_one_line(page, width)
        check_modal_controls_fit(page, width)
        if width < 900:
            check_tap_targets(page, width, ROSTER_BUTTONS, 'accountability')
            assert page.evaluate("document.querySelectorAll('%s').length" % THUMB_BUTTONS), (
                f'accountability @ {width}px: no mark-present tick rendered -- fixture is stale')
            check_tap_targets(page, width, THUMB_BUTTONS, 'mark-present / set status', THUMB_TARGET_PX)

        check_topbar(page, width, 'dashboard', 'dashTopbarSlot')
        check_billing_back(page, width)
        page.evaluate(ENTER_UNIT_JS, ROOT_UNIT_ID)
        check_billing_page(page, width)

        page.evaluate('openDirectory()')
        page.wait_for_timeout(50)
        check_no_horizontal_overflow(page, width, 'directory')

        page.evaluate('closeDirectoryPage(); openAvailability()')
        page.wait_for_timeout(100)
        check_no_horizontal_overflow(page, width, 'availability')
        page.evaluate('closeAvailabilityPage()')

        check_full_accountability(page, width)

        # Units: four levels of indent and leader chips.
        page.evaluate('(async () => { openUnits(); await refreshUnitsPage(); })()')
        page.wait_for_timeout(50)
        assert page.evaluate("document.querySelectorAll('.unit-chip-user, .unit-chip-owner').length"), (
            f'units @ {width}px: no leader chips rendered — fixture is stale')
        check_no_horizontal_overflow(page, width, 'units')
        page.evaluate('closeUnits()')

        # Settings: every section, and the settings nav that replaces the main one.
        check_settings(page, width)

        # A soldier page, with the "Edit person" button the hero grew.
        page.evaluate('openSoldierPage(1)')
        page.wait_for_timeout(50)
        assert page.evaluate("!!document.querySelector('.soldier-hero-edit')"), (
            f'soldier @ {width}px: the Edit person button did not render')
        check_no_horizontal_overflow(page, width, 'soldier')
        page.evaluate('closeSoldierPage(); render()')

        # Formation mode is full-screen, so short viewports are the real test —
        # the five reason buttons must still fit on the smallest phone.
        for height in (568, 900):
            page.set_viewport_size({'width': width, 'height': height})
            page.evaluate('startFormation()')
            check_formation_fits(page, width, height, 'present/away')
            page.evaluate('formationAsk()')
            check_formation_fits(page, width, height, 'reason picker')
            page.evaluate("formationPick('excused')")
            check_formation_fits(page, width, height, 'excused reason')
            # Leave / Pass / TDY ask until when; both states must fit.
            page.evaluate("formationBack(); formationPick('leave')")
            check_formation_fits(page, width, height, 'leave until when')
            page.evaluate("formationUntilPicked(addDaysStr(getTodayStr(), 13))")
            check_formation_fits(page, width, height, 'leave until a date')
            check_no_horizontal_overflow(page, width, 'formation')
            page.evaluate('exitFormation()')
        page.set_viewport_size({'width': width, 'height': 900})

        # The platform dashboard: two nine-column tables on a 320px phone.
        # They scroll inside their own wrappers; the page must not.
        page.evaluate('(async () => { await openAdmin(false); })()')
        page.wait_for_timeout(50)
        assert page.evaluate("document.querySelectorAll('#adminScreen .admin-table tbody tr').length >= 4"), (
            f'admin @ {width}px: the dashboard tables did not render — fixture is stale')
        check_no_horizontal_overflow(page, width, 'admin')
        check_nothing_clips_inside(page, width, '.admin-total', 'admin totals')
        # The revenue tiles and the watchlist cards are new surfaces with the
        # same failure mode as the totals strip: a long money string or an
        # email that will not wrap pushes the card past its own edge.
        assert page.evaluate("document.querySelectorAll('#adminScreen .admin-watch').length >= 3"), (
            f'admin @ {width}px: the watchlist did not render — fixture is stale')
        check_nothing_clips_inside(page, width, '.admin-watch', 'admin watchlist')
        if width < 900:
            check_tap_targets(page, width, '#adminScreen button', 'admin')

        for w in ADMIN_SWEEP_WIDTHS:
            page.set_viewport_size({'width': w, 'height': 900})
            check_nothing_clips_inside(page, w, '.admin-total', 'admin totals')
            check_no_horizontal_overflow(page, w, 'admin')
        page.set_viewport_size({'width': width, 'height': 900})

        # Signing out has to TAKE every other tenant's name and owner email,
        # not merely hide them: this is a shared machine.
        page.evaluate('window.__realShowLoginScreen()')
        left = page.evaluate("[adminData, document.getElementById('adminScreen').innerHTML]")
        assert left == [None, ''], f'admin data survived sign-out: {str(left)[:200]}'
        assert not page.evaluate("!!document.querySelector('#billingBanner .billing-banner')"), (
            f'sign-out @ {width}px: the billing banner survived sign-out')
        assert page.evaluate("document.getElementById('billingScreen').innerHTML") == '', (
            f'sign-out @ {width}px: the billing screen kept its markup through sign-out')
        page.evaluate(INIT_JS, fixture)

        # First run: the signed-in user belongs to no unit yet. Last, because
        # it swaps the platoon screen out from under everything above.
        page.evaluate('showCreateUnitScreen()')
        # The panel is centred in a flex column, so a panel too wide to shrink
        # hangs off *both* edges — half of which scrollWidth cannot see. That
        # is what check_fits_width is for, so it is asked first.
        check_fits_width(page, width, '#createUnitScreen .login-card', 'create unit')
        check_no_horizontal_overflow(page, width, 'create unit')


def main():
    try:
        httpd, thread, port = start_server()
        try:
            base_url = f'http://127.0.0.1:{port}'
            with sync_playwright() as pw:
                try:
                    browser = pw.chromium.launch()
                except PlaywrightError:
                    print(SKIP_PREFIX + 'playwright chromium binary not installed' + SKIP_SUFFIX)
                    return
                try:
                    page = browser.new_page()
                    run_checks(page, base_url)
                finally:
                    browser.close()
        finally:
            stop_server(httpd, thread)
        print('ok')
    finally:
        dbharness.teardown(_schema)


if __name__ == '__main__':
    main()
