# Full accountability (100% check) — design

## The gap

Daily accountability treats anyone on a current absence (leave, pass, TDY,
other, FTR, late, excused) as accounted for by the absence itself: only
soldiers who are `present` and not marked today are "unaccounted". There is
no way to run the other kind of check every unit does — holiday block leave
check-ins, severe weather, an incident — where **every** soldier, wherever
they are, has to be personally reached and confirmed, and the commander needs
"118 of 120, these two not reached" by a deadline.

## What it is

A **full accountability check**: a named, time-bounded event a leader starts
for a unit. Every soldier in that unit's subtree is on it, including those on
an absence and those flagged `no_formation`. Leaders across the subtree work
it at the same time (each squad leader calls their own people), marking each
soldier:

| result      | meaning                                         | counts as accounted |
|-------------|-------------------------------------------------|---------------------|
| `pending`   | not yet checked (the start state; also "clear") | no                  |
| `accounted` | reached / seen, OK                              | yes                 |
| `help`      | reached, needs assistance                       | yes (flagged)       |
| `unreached` | tried, could not reach                          | no                  |

with an optional **method** (`in_person`, `phone`, `text`, `formation`,
`other`, or empty) and an optional **note** (max 200 chars: where they are,
what they need, when tried). A check is **complete** when nobody is
`pending` or `unreached`. Closing it freezes it and produces a report; closed
checks are history.

It **never changes daily status**. It does not mark anyone present, does not
touch absences, and is not part of the daily report. It reads the roster's
status only to show context ("Leave · to 3JAN · Dallas").

## Rules

- **One open check per unit** (owner ruling 2026-12-28; it used to be one per
  soldier). Starting a second on unit U is a 409 `check_open` with the existing
  check's summary, but a platoon may run its own inside the company's, with its
  own count and report. It starts with everyone pending. Serialised per root
  with `pg_advisory_xact_lock(CHECK_LOCK_KEY, root_id)`, backed by a partial
  unique index on `(unit_id) WHERE closed_at = ''`.
- **Marks carry between open checks that cover the same soldier**, in either
  direction (`full_accountability.carries()`), so nobody is marked twice. A
  mark both checks share follows any change to it, an Undo included. Otherwise
  only news travels: a first answer, someone reached after all, someone who
  needs help after all. A different "Needs help" is never replaced, nor a
  different mark cleared. Marks made before a check was started are not copied
  into it. Closing or deleting one check leaves the others as they are.
- **Who sees a check:** anyone whose subtree contains the check's unit, *and*
  anyone below it (a squad leader works the company's check). A viewer below
  the check's unit gets only the entries inside their own subtree; the
  check-wide counts are always included (numbers only, no names).
- **Who marks:** any attached leader, for entries whose `unit_id` is in their
  subtree, while the check is open. Last write wins, unless the mark says what
  its sender saw (`seen_result`, below) and that has changed; `marked_by` /
  `marked_at` record who.
- **Who closes:** anyone whose subtree contains the check's unit. **Who
  deletes** (a check started by mistake, open or closed): the same, and only
  the starter or an owner.
- **Roster sync while open.** Entries are a snapshot. Every read of an open
  check first runs `_reconcile_absences()` (as a roster read does) then syncs:
  adds a `pending` entry for any soldier now in the check's subtree who has
  none; deletes `pending` entries of soldiers no longer in it (a marked entry
  stays — it is a record that a person was reached); refreshes each entry's
  rank/name/unit/status snapshot. Closing runs the sync one last time, then
  the entries never change again.

## Data

Two tenant tables (RLS policy `tenant` like every other):

```
accountability_checks
  id          INTEGER IDENTITY PK
  root_id     INTEGER NOT NULL
  unit_id     INTEGER NOT NULL
  title       TEXT NOT NULL DEFAULT ''      -- optional, max 80
  started_by  TEXT NOT NULL                 -- username
  started_at  TEXT NOT NULL                 -- app_stamp()
  closed_by   TEXT NOT NULL DEFAULT ''
  closed_at   TEXT NOT NULL DEFAULT ''      -- '' = open
  UNIQUE INDEX accountability_checks_one_open ON (unit_id) WHERE closed_at = ''

accountability_entries
  check_id    INTEGER NOT NULL REFERENCES accountability_checks(id) ON DELETE CASCADE
  person_id   INTEGER NOT NULL              -- not an FK: history outlives the soldier
  root_id     INTEGER NOT NULL
  unit_id     INTEGER NOT NULL
  rank, last, first                         -- snapshot
  status, from_date, to_date, detail        -- snapshot of personnel status/from/to/notes
  result      TEXT NOT NULL DEFAULT 'pending'
  method      TEXT NOT NULL DEFAULT ''
  note        TEXT NOT NULL DEFAULT ''
  marked_by   TEXT NOT NULL DEFAULT ''
  marked_at   TEXT NOT NULL DEFAULT ''
  PRIMARY KEY (check_id, person_id)
```

Both ride along in backup v3 as one optional key, `accountability_checks`,
each check (unit by slug, no id) carrying its `entries` (persons through the
restore's person map; an entry whose soldier is not in the file — deleted
since — is dropped into `skipped_rows`, as is one with a result or method the
app would not write).

`full_accountability.py` is the rule, pure like `duty_rotation.py`:
`counts(entries)`, `report_text(check, entries, groups, now_label)`. The
server returns the report text so the web and iOS apps never re-implement it.

## API

All under `attached_required`, JSON, audited with `log_action()`.

### `GET /api/checks?unit=<id>`
The checks relevant to the viewed unit: `open` — open checks on the unit, an
ancestor, or a descendant, its own first, then above (nearest first), then
below, each with `scope`: `own`, `above` or `below`; `history` — the 30 most recent closed checks on
the unit or a descendant (and on an ancestor, for a viewer below it).
```json
{"open": [Summary], "history": [Summary]}
```
`Summary`:
```json
{"id": 7, "unit_id": 3, "unit_name": "B Co", "title": "Holiday block leave",
 "started_by": "jsmith", "started_at": "2026-12-27 14:00:00",
 "closed_by": "", "closed_at": "", "open": true,
 "counts": {"total": 120, "accounted": 100, "help": 1, "unreached": 2, "pending": 17},
 "can_close": true, "can_delete": true}
```
`counts.accounted` excludes `help`; "accounted for" in the UI is
`accounted + help`.

### `POST /api/checks` `{unit_id, title?}`
Starts a check. 201 `{check: Summary}`. 409 `{error: 'check_open', check:
Summary}` when this unit already has one open. `unit_id` through `_unit_gate()` (404 /
403). Audit `CHECK_START`.

### `GET /api/checks/<id>`
```json
{"check": Summary,
 "entries": [Entry],          // only those inside the caller's subtree
 "partial": false,            // true when entries are a subset of the check
 "also_open": [{"id": 9, "unit_id": 5, "unit_name": "1st PLT", "title": ""}],
                              // other open checks these soldiers are on, that the caller can see
 "report": "FULL ACCOUNTABILITY\n..."}
```
`Entry`:
```json
{"person_id": 41, "unit_id": 5, "unit_name": "1st PLT",
 "rank": "SGT", "last": "Doe", "first": "John",
 "status": "leave", "from_date": "2026-12-20", "to_date": "2027-01-03", "detail": "",
 "result": "pending", "method": "", "note": "",
 "marked_by": "", "marked_at": "",
 "present_today": false}
```
`present_today` is `status == 'present' and present_date == today` (open
checks only; false on a closed one) — it powers "mark everyone at today's
formation". 404 for another tenant's check or one the caller cannot see.

### `POST /api/checks/<id>/marks` `{marks: [{person_id, result, method?, note?}]}`
One to 500 marks in one transaction. `result` one of the four, `method` one of
the methods or empty (forced empty for `pending`), `note` trimmed, ≤ 200
chars (`pending` clears it). A mark may also carry `seen_result`, the result
its sender was looking at; if any of them differs from what is stored, nothing
is written and the answer is 409 `{error: 'mark_changed', message, report,
entries: [Entry]}` with the entries that changed, so a tap on a list seconds old cannot
replace another leader's "needs help" unseen. Without it the mark is not
checked. An Undo also carries `seen_marked_by` and `seen_marked_at`, the mark it
takes back, checked the same way: another leader's newer mark with the same
result (a better note) is not that mark, so it stays. Every person must have an entry on this check
inside the caller's subtree, else the whole batch is refused (400 unknown
person, 403 outside subtree). 409 `check_closed` on a closed check. Returns
`{check: Summary, report: string, entries: [Entry]}` (the changed entries, and
the report including them, so a copy straight after a mark is current). Audit
`CHECK_MARK`, one row per request.

### `POST /api/checks/<id>/read-list` `{text?, image?}`

Quick mark. `text` up to 6000 characters, `image` a base64 JPEG up to 3 MB; at
least one. Claude reads the list; nothing is written. Answer:
`{matched: [{person_id, written}], check: [{written, why, candidates: [person_id]}]}`.
`matched` is safe to mark (send it to `.../marks` with `seen_result`, skipping
anyone already `accounted` or `help`). `why` is `no_match`, `ambiguous`,
`not_accounted`, `unreadable` or `unsure`. 404 where quick add is off, 409
`check_closed`, 413 too large, 429 within 3 s, 503 when Claude gave no usable
answer. A caller below the check's unit sends, and gets back, only their own.

### `POST /api/checks/<id>/close`
200 `{check: Summary, report}`. 409 `check_closed` if already closed, 403 if
the caller's subtree does not contain the check's unit. Audit `CHECK_CLOSE`.

### `DELETE /api/checks/<id>`
200. Starter or owner, with the check's unit in their subtree. Audit
`CHECK_DELETE`.

## Report text

Built server-side:

```
FULL ACCOUNTABILITY
B Co - Holiday block leave
Started 27 Dec 2026 1400 by jsmith
Closed 27 Dec 2026 1530 by jsmith          (or: In progress, 27 Dec 2026 1512)
120 Assigned | 118 Accounted for | 2 Not reached | 0 Pending
1 needs assistance

BY UNIT
HQ        10/10
1st PLT   38/40

NEEDS ASSISTANCE 1
SGT   Doe, John  1st PLT | Leave to 3JAN | Phone | flat tire in Waco

NOT REACHED 2
PENDING 0
ACCOUNTED 117
SGT   Smith, Al  HQ | Present | In person
```

## Web app

Full page `/<unit>/full-accountability` (`body.fullacc-active`, copy the
directory page pattern). Entry points: the sidebar nav, the Accountability
"More" menu, the home status card, and a banner on the roster while an open
check covers the viewed unit ("Full accountability in progress — 82 of 120.
Continue"). With no open check: an explanation, a "Start full
accountability" button (optional title) and the history list. The page opens
straight on the unit's own check, or the nearest one above it; one that is only
below it is listed, with Start still offered. A check seen from a unit below it
links to that unit's own check, or to starting it. With one open:
progress (bar, counts), filter chips (To do = pending + not reached, Needs
help, Accounted, All), search, rows grouped by sub-unit in tree order, rank
sort within. Each row: rank last, first; sub-unit; the status context; a
one-tap **Accounted** button; tapping the row opens a sheet with the methods
(each marks accounted with that method), Needs assistance, Couldn't reach, a
note, and Clear. "Mark N at today's formation" bulk-marks `present_today`
pending entries as `accounted` / `formation`. "Copy report" any time; "Close
& report" confirms when anyone is pending or not reached. Polls every 20 s
while open and visible, on the list as well as on a check.

A soldier who is not away reads as present only if they were marked today
(`present_today`); otherwise no daily status is shown, here or in the report.
Every mark, single or bulk, offers Undo. The sheet's note has its own "Save
note", and stays open with the text if a save fails. Viewing a sub-unit shows
its own people first, with "Show all of <unit>". A viewer below the check's
unit gets a report headed `<their unit> only, part of the <unit> check`.

## iOS app

Same API. A "Full accountability" screen reachable from Home and the
roster's banner: start, list/filter/search, swipe or tap to mark with
method/note, bulk formation mark, close, share/copy the server's report,
history read-only.
