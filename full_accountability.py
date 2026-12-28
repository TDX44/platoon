"""Full accountability (the 100% check). Pure: no Flask, no DB, no clock.

A check puts every soldier of a unit's subtree on one list, whatever their
daily status, and leaders mark each one reached or not. This module is the
vocabulary, the counts and the report text; the routes in server.py feed it
rows and hand its answers to both the web and the iOS app, so neither client
re-implements the report. tests/test_full_accountability.py drives it
directly.
"""

RESULTS = ('pending', 'accounted', 'help', 'unreached')
METHODS = ('', 'in_person', 'phone', 'text', 'formation', 'other')
NOTE_MAX = 200
TITLE_MAX = 80

METHOD_LABELS = {'in_person': 'In person', 'phone': 'Phone', 'text': 'Text',
                 'formation': 'At formation', 'other': 'Other'}
STATUS_LABELS = {'present': 'Present', 'leave': 'Leave', 'pass': 'Pass', 'tdy': 'TDY',
                 'other': 'Other', 'ftr': 'FTR', 'late': 'Late', 'excused': 'Excused'}
SAME_DAY = ('late', 'excused')

# The frontend's RANK_ORDER; an unknown rank sorts after every known one.
RANK_ORDER = ('COL', 'LTC', 'MAJ', 'CPT', '1LT', '2LT',
              'CW5', 'CW4', 'CW3', 'CW2', 'WO1',
              'CSM', 'SGM', '1SG', 'MSG', 'SFC', 'SSG', 'SGT', 'CPL',
              'SPC', 'PFC', 'PV2', 'PVT')
_MONTHS = ('Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec')


def validate_mark(mark):
    """(person_id, result, method, note) or (None, error message).

    A pending mark is a clear: it carries no method and no note."""
    if not isinstance(mark, dict):
        return None, 'Each mark must be an object.'
    pid = mark.get('person_id')
    if not isinstance(pid, int) or isinstance(pid, bool):
        return None, 'person_id must be a number.'
    result = mark.get('result')
    if result not in RESULTS:
        return None, 'result must be one of ' + ', '.join(RESULTS) + '.'
    method = mark.get('method') or ''
    if method not in METHODS:
        return None, 'Unknown method.'
    note = mark.get('note') or ''
    if not isinstance(note, str):
        return None, 'note must be text.'
    note = ' '.join(note.split())
    if len(note) > NOTE_MAX:
        return None, f'Keep the note under {NOTE_MAX} characters.'
    if result == 'pending':
        method, note = '', ''
    return (pid, result, method, note), None


def clean_title(raw):
    """The optional title, whitespace folded; None when it is not text or too long."""
    if raw is None:
        return ''
    if not isinstance(raw, str):
        return None
    title = ' '.join(raw.split())
    return title if len(title) <= TITLE_MAX else None


def counts(entries):
    out = {'total': 0, 'accounted': 0, 'help': 0, 'unreached': 0, 'pending': 0}
    for e in entries:
        out['total'] += 1
        out[e['result'] if e['result'] in out else 'pending'] += 1
    return out


def accounted_for(c):
    """Reached, whether or not they need help."""
    return c['accounted'] + c['help']


def rank_key(e):
    rank = e.get('rank') or ''
    return (RANK_ORDER.index(rank) if rank in RANK_ORDER else len(RANK_ORDER),
            (e.get('last') or '').lower(), (e.get('first') or '').lower())


def stamp_label(stamp):
    """'2026-12-27 14:05:00' -> '27 Dec 2026 1405'; anything else as given."""
    try:
        day, clock = stamp.split(' ')
        y, m, d = day.split('-')
        return f'{int(d)} {_MONTHS[int(m) - 1]} {y} {clock[:2]}{clock[3:5]}'
    except (ValueError, IndexError, AttributeError):
        return stamp or ''


def short_date(iso):
    """'2027-01-03' -> '3JAN', the roster's short form."""
    try:
        y, m, d = iso.split('-')
        return f'{int(d)}{_MONTHS[int(m) - 1].upper()}'
    except (ValueError, IndexError, AttributeError):
        return ''


def status_context(e):
    """'Leave to 3JAN | Dallas' — the daily status the check was worked against.

    'present' on the roster only means "not on an absence". Where the caller
    says nobody marked them present today (present_today False), it is left out:
    "Present" beside a soldier nobody has reached would be a false report."""
    status = e.get('status') or 'present'
    if status == 'present' and e.get('present_today') is False:
        return ''
    label = STATUS_LABELS.get(status, status)
    parts = [label]
    if status != 'present' and status not in SAME_DAY and e.get('to_date'):
        parts[0] = f'{label} to {short_date(e["to_date"])}'
    detail = (e.get('detail') or '').strip()
    if status != 'present' and detail:
        parts.append(detail)
    return ' | '.join(parts)


def carries(before, other, result):
    """Whether a new mark also answers for the same soldier on another open
    check that covers them (a platoon's inside the company's).

    before   the soldier's entry on the check being marked, as it was
    other    their entry on the other check
    result   the new mark's result

    An entry still holding the same mark follows it, so an Undo or a correction
    reaches both. Otherwise only news travels: a first answer, someone reached
    after all, or someone who turns out to need help. A different "Needs help"
    on the other check is never replaced, nor a different mark cleared."""
    mark = ('result', 'method', 'note', 'marked_by', 'marked_at')
    if all((before.get(k) or '') == (other.get(k) or '') for k in mark):
        return True
    return result in {'pending': ('accounted', 'help', 'unreached'),
                      'unreached': ('accounted', 'help'),
                      'accounted': ('help',)}.get(other['result'], ())


def _name(e):
    first = e.get('first') or ''
    return f'{(e.get("rank") or "").ljust(5)} {e.get("last") or ""}{", " + first if first else ""}'


def _line(e, unit_name):
    parts = []
    if unit_name:
        parts.append(unit_name)
    context = status_context(e)
    if context:
        parts.append(context)
    if e.get('method'):
        parts.append(METHOD_LABELS.get(e['method'], e['method']))
    if e.get('note'):
        parts.append(e['note'])
    return f'{_name(e)}  ' + ' | '.join(parts) if parts else _name(e)


def report_text(check, entries, group_of, groups, now_label=''):
    """The check as plain text, for copying into whatever the unit reports on.

    check     {'unit_name', 'title', 'started_at', 'started_by', 'closed_at', 'closed_by'}
              and, for a viewer below the check's unit, 'part_of': unit_name is
              then the viewer's own unit and part_of the check's, so one
              squad's lines can never be read as the company's report.
    entries   the entries to report (a viewer below the check's unit passes
              only their own).
    group_of  entry -> the key of the sub-unit it is reported under.
    groups    [(key, label)] in tree order, for the BY UNIT block; [] for none.
    now_label 'In progress' time for an open check.
    """
    c = counts(entries)
    head = check.get('unit_name') or ''
    if check.get('title'):
        head = f'{head} - {check["title"]}'
    lines = ['FULL ACCOUNTABILITY', head]
    if check.get('part_of'):
        lines.append(f'{check.get("unit_name") or ""} only, part of the {check["part_of"]} check')
    lines.append(f'Started {stamp_label(check.get("started_at"))} by {check.get("started_by") or ""}')
    if check.get('closed_at'):
        lines.append(f'Closed {stamp_label(check["closed_at"])} by {check.get("closed_by") or ""}')
    else:
        lines.append(f'In progress, {now_label}' if now_label else 'In progress')
    lines.append(f'{c["total"]} Assigned | {accounted_for(c)} Accounted for | '
                 f'{c["unreached"]} Not reached | {c["pending"]} Pending')
    if c['help']:
        lines.append(f'{c["help"]} need{"s" if c["help"] == 1 else ""} assistance')

    if len(groups) > 1:
        tally = {}
        for e in entries:
            t = tally.setdefault(group_of(e), [0, 0])
            t[1] += 1
            if e['result'] in ('accounted', 'help'):
                t[0] += 1
        width = max(len(label) for _, label in groups)
        lines += ['', 'BY UNIT']
        lines += [f'{label.ljust(width)}  {tally[key][0]}/{tally[key][1]}' for key, label in groups if key in tally]
    label_of = dict(groups)

    sections = (('NEEDS ASSISTANCE', 'help'), ('NOT REACHED', 'unreached'),
                ('PENDING', 'pending'), ('ACCOUNTED', 'accounted'))
    for heading, result in sections:
        rows = sorted((e for e in entries if e['result'] == result), key=rank_key)
        if not rows and result == 'help':
            continue
        lines += ['', f'{heading} {len(rows)}']
        lines += [_line(e, label_of.get(group_of(e), '') if len(groups) > 1 else '') for e in rows]
    return '\n'.join(lines)
