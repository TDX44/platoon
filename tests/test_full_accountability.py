"""Full accountability (the 100% check) — run with: python tests/test_full_accountability.py

full_accountability.py is the vocabulary, counts and report text; the
/api/checks routes snapshot a unit's whole subtree (absent soldiers too),
let leaders across it mark people, and never touch daily status.
"""
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(_HERE))
sys.path.insert(0, _HERE)
import dbharness  # noqa: E402
_schema = dbharness.setup()

import full_accountability as fa  # noqa: E402
import server  # noqa: E402

T = dbharness.make_tree('Check Co')
OTHER = dbharness.make_tree('Check Other Co')


def sql(query, args=()):
    conn = dbharness.owner_conn()
    try:
        cur = conn.execute(query, args)
        rows = cur.fetchall() if cur.description else None
        conn.commit()
        return rows
    finally:
        conn.close()


SQUAD = sql("INSERT INTO units (parent_id, root_id, kind, name, slug) VALUES (%s, %s, 'squad', '1st Squad', '1st-squad') "
            'RETURNING id', (T['child'], T['root']))[0]['id']
OWNER = dbharness.make_user(T['root'], 'owner', 'chkboss')
LEADER = dbharness.make_user(T['child'], 'leader', 'chkplt')
LEADER2 = dbharness.make_user(T['child'], 'leader', 'chkplt2')
SQUADLDR = dbharness.make_user(SQUAD, 'leader', 'chksquad')
OUTSIDER = dbharness.make_user(OTHER['root'], 'owner', 'chkother')


def person(last, unit_id, status='present', **kw):
    cols = {'rank': kw.get('rank', 'SPC'), 'last': last, 'first': 'X', 'unit_id': unit_id,
            'root_id': T['root'], 'status': status, 'from_date': kw.get('from_date', ''),
            'to_date': kw.get('to_date', ''), 'notes': kw.get('notes', ''),
            'present_date': kw.get('present_date', ''), 'no_formation': kw.get('no_formation', False)}
    keys = ', '.join(cols)
    marks = ', '.join(['%s'] * len(cols))
    return sql(f'INSERT INTO personnel ({keys}) VALUES ({marks}) RETURNING id', tuple(cols.values()))[0]['id']


def client_as(user):
    dbharness.as_user(user)
    return server.app.test_client()


def check_rule():
    ok, err = fa.validate_mark({'person_id': 3, 'result': 'accounted', 'method': 'phone', 'note': '  at  home '})
    assert ok == (3, 'accounted', 'phone', 'at home') and err is None, (ok, err)
    assert fa.validate_mark({'person_id': 3, 'result': 'pending', 'method': 'phone', 'note': 'x'})[0] == \
        (3, 'pending', '', '')
    for bad in ({'person_id': '3', 'result': 'accounted'}, {'person_id': True, 'result': 'accounted'},
                {'person_id': 3, 'result': 'present'}, {'person_id': 3, 'result': 'help', 'method': 'fax'},
                {'person_id': 3, 'result': 'help', 'note': 'x' * 201}, {'person_id': 3, 'result': 'help', 'note': 5},
                'nope'):
        assert fa.validate_mark(bad)[0] is None, bad
    assert fa.clean_title(None) == '' and fa.clean_title(' Block  leave ') == 'Block leave'
    assert fa.clean_title('x' * 81) is None and fa.clean_title(7) is None
    entries = [
        {'rank': 'PVT', 'last': 'Able', 'first': 'A', 'unit_id': 1, 'status': 'present', 'result': 'accounted',
         'method': 'formation', 'note': ''},
        {'rank': 'SGT', 'last': 'Baker', 'first': 'B', 'unit_id': 2, 'status': 'leave', 'to_date': '2027-01-03',
         'detail': 'Dallas', 'result': 'help', 'method': 'phone', 'note': 'flat tire'},
        {'rank': 'XYZ', 'last': 'Charlie', 'first': '', 'unit_id': 2, 'status': 'late', 'to_date': '2026-12-27',
         'detail': 'car', 'result': 'unreached', 'method': '', 'note': ''},
        {'rank': 'SPC', 'last': 'Dog', 'first': 'D', 'unit_id': 2, 'status': 'tdy', 'result': 'pending'},
    ]
    c = fa.counts(entries)
    assert c == {'total': 4, 'accounted': 1, 'help': 1, 'unreached': 1, 'pending': 1}, c
    assert fa.accounted_for(c) == 2
    assert fa.status_context(entries[1]) == 'Leave to 3JAN | Dallas'
    assert fa.status_context(entries[2]) == 'Late | car'        # same-day: no date
    assert fa.status_context(entries[0]) == 'Present'
    # Not away, but nobody marked them today: never reported as "Present".
    assert fa.status_context(dict(entries[0], present_today=False)) == ''
    assert fa.status_context(dict(entries[0], present_today=True)) == 'Present'
    assert fa.status_context(dict(entries[1], present_today=False)) == 'Leave to 3JAN | Dallas'
    assert fa.stamp_label('2026-12-27 14:05:00') == '27 Dec 2026 1405'
    assert [e['last'] for e in sorted(entries, key=fa.rank_key)] == ['Baker', 'Dog', 'Able', 'Charlie']
    check = {'unit_name': 'B Co', 'title': 'Block leave', 'started_at': '2026-12-27 14:00:00',
             'started_by': 'jsmith', 'closed_at': '', 'closed_by': ''}
    keys = {1: None, 2: 2}
    text = fa.report_text(check, entries, lambda e: keys[e['unit_id']], [(None, 'HQ'), (2, '1st PLT')],
                          '27 Dec 2026 1512')
    lines = text.split('\n')
    assert lines[:6] == ['FULL ACCOUNTABILITY', 'B Co - Block leave', 'Started 27 Dec 2026 1400 by jsmith',
                         'In progress, 27 Dec 2026 1512',
                         '4 Assigned | 2 Accounted for | 1 Not reached | 1 Pending', '1 needs assistance'], lines
    assert 'BY UNIT' in lines and 'HQ       1/1' in lines and '1st PLT  1/3' in lines, lines
    assert 'SGT   Baker, B  1st PLT | Leave to 3JAN | Dallas | Phone | flat tire' in lines, lines
    assert 'NOT REACHED 1' in lines and 'PENDING 1' in lines and 'ACCOUNTED 1' in lines
    # No sub-units: no BY UNIT, no unit column; no one needing help: no section.
    text = fa.report_text(dict(check, title='', closed_at='2026-12-27 16:00:00', closed_by='boss'),
                          [entries[0]], lambda e: None, [])
    assert 'BY UNIT' not in text and 'NEEDS ASSISTANCE' not in text and 'Closed 27 Dec 2026 1600 by boss' in text
    assert 'PVT   Able, A  Present | At formation' in text, text
    # A viewer below the check's unit: headed as their unit, and says so.
    text = fa.report_text(dict(check, unit_name='1st SQD', part_of='B Co'), [entries[3]], lambda e: None, [], 'now')
    assert text.split('\n')[1:4] == ['1st SQD - Block leave', '1st SQD only, part of the B Co check',
                                     'Started 27 Dec 2026 1400 by jsmith'], text
    # Nothing to say about them is a bare name, no trailing separator.
    text = fa.report_text(check, [dict(entries[0], result='pending', method='', present_today=False)],
                          lambda e: None, [])
    assert 'PVT   Able, A' in text.split('\n'), text


def check_flow():
    today = sql("SELECT to_char(now() AT TIME ZONE 'America/Chicago', 'YYYY-MM-DD') AS d")[0]['d']
    hq = person('Hq', T['root'], present_date=today)
    plt_present = person('Present', T['child'], present_date=today)
    plt_leave = person('Leaver', T['child'], 'leave', from_date='2026-01-01', to_date='2099-01-01',
                       notes='Dallas')
    sq_tdy = person('Tdy', SQUAD, 'tdy', from_date='2026-01-01', to_date='2099-01-01', notes='ALC - Fort Bliss')
    sq_noform = person('Noform', SQUAD, no_formation=True)
    sql("INSERT INTO scheduled_events (person_id, unit_id, root_id, status, from_date, to_date, state) "
        "VALUES (%s, %s, %s, 'leave', '2026-01-01', '2099-01-01', 'active'), "
        "(%s, %s, %s, 'tdy', '2026-01-01', '2099-01-01', 'active')",
        (plt_leave, T['child'], T['root'], sq_tdy, SQUAD, T['root']))

    # Validation and gates on start.
    c = client_as(LEADER)
    assert c.post('/api/checks', json={'unit_id': OTHER['root']}).status_code == 404
    assert c.post('/api/checks', json={'unit_id': T['root']}).status_code == 403
    assert c.post('/api/checks', json={'unit_id': T['child'], 'title': 'x' * 81}).status_code == 400
    assert c.post('/api/checks', json={}).status_code == 400
    r = c.post('/api/checks', json={'unit_id': T['child'], 'title': ' Block leave '})
    assert r.status_code == 201, r.get_json()
    chk = r.get_json()['check']
    cid = chk['id']
    assert chk['title'] == 'Block leave' and chk['open'] and chk['can_close'] and chk['can_delete']
    assert chk['counts'] == {'total': 4, 'accounted': 0, 'help': 0, 'unreached': 0, 'pending': 4}, chk

    # One open check per unit.
    r = client_as(LEADER2).post('/api/checks', json={'unit_id': T['child']})
    assert r.status_code == 409 and r.get_json()['error'] == 'check_open' and r.get_json()['check']['id'] == cid

    # Everyone in the subtree, absent and no-formation included; the HQ soldier is not.
    body = client_as(LEADER).get(f'/api/checks/{cid}').get_json()
    by_id = {e['person_id']: e for e in body['entries']}
    assert set(by_id) == {plt_present, plt_leave, sq_tdy, sq_noform}, by_id
    assert hq not in by_id and body['partial'] is False
    assert by_id[plt_leave]['status'] == 'leave' and by_id[plt_leave]['detail'] == 'Dallas'
    assert by_id[sq_tdy]['unit_name'] == '1st Squad'
    assert by_id[plt_present]['present_today'] is True and by_id[sq_noform]['present_today'] is False
    assert body['report'].startswith('FULL ACCOUNTABILITY\n2nd Platoon - Block leave\n'), body['report']
    assert 'In progress, ' in body['report']

    # A squad leader sees the platoon's check, only their own people, whole counts.
    sq = client_as(SQUADLDR)
    lst = sq.get(f'/api/checks?unit={SQUAD}').get_json()
    assert [x['id'] for x in lst['open']] == [cid] and lst['open'][0]['can_close'] is False
    assert lst['open'][0]['can_delete'] is False
    body = sq.get(f'/api/checks/{cid}').get_json()
    assert body['partial'] is True and {e['person_id'] for e in body['entries']} == {sq_tdy, sq_noform}
    assert body['check']['counts']['total'] == 4
    # Their report is plainly the squad's: its name, its numbers, no BY UNIT
    # line crediting the squad's count to a unit above it.
    head = body['report'].split('\n')
    assert head[1:3] == ['1st Squad - Block leave', '1st Squad only, part of the 2nd Platoon check'], head
    assert '2 Assigned | 0 Accounted for | 0 Not reached | 2 Pending' in head, head
    assert 'BY UNIT' not in head, head
    # The soldier nobody marked today is not reported "Present".
    assert 'Noform' in body['report'] and 'Present' not in body['report'], body['report']
    # ...and may mark them, but nobody outside the squad.
    r = sq.post(f'/api/checks/{cid}/marks', json={'marks': [{'person_id': sq_tdy, 'result': 'accounted',
                                                               'method': 'phone', 'note': 'at Bliss'}]})
    assert r.status_code == 200, r.get_json()
    got = r.get_json()
    assert [e['person_id'] for e in got['entries']] == [sq_tdy] and got['entries'][0]['marked_by'] == 'chksquad'
    assert got['check']['counts']['accounted'] == 1
    r = sq.post(f'/api/checks/{cid}/marks', json={'marks': [{'person_id': plt_leave, 'result': 'accounted'}]})
    assert r.status_code == 403
    assert sq.post(f'/api/checks/{cid}/close').status_code == 403
    assert sq.delete(f'/api/checks/{cid}').status_code == 403

    # Batch rules: all or nothing.
    c = client_as(LEADER)
    r = c.post(f'/api/checks/{cid}/marks', json={'marks': [{'person_id': plt_leave, 'result': 'help'},
                                                             {'person_id': hq, 'result': 'accounted'}]})
    assert r.status_code == 400
    assert c.post(f'/api/checks/{cid}/marks', json={'marks': []}).status_code == 400
    assert c.post(f'/api/checks/{cid}/marks', json={'marks': [{'person_id': plt_leave, 'result': 'x'}]}).status_code == 400
    r = c.post(f'/api/checks/{cid}/marks', json={'marks': [
        {'person_id': plt_leave, 'result': 'help', 'method': 'phone', 'note': 'flat tire'},
        {'person_id': plt_present, 'result': 'accounted', 'method': 'formation'},
        {'person_id': sq_noform, 'result': 'unreached'}]})
    assert r.status_code == 200, r.get_json()
    assert r.get_json()['check']['counts'] == {'total': 4, 'accounted': 2, 'help': 1, 'unreached': 1, 'pending': 0}
    # Copied straight after the mark, the report has to include it.
    assert 'NEEDS ASSISTANCE 1' in r.get_json()['report'] and 'flat tire' in r.get_json()['report']
    # A tap on a stale list does not replace a result its sender never saw,
    # and the whole batch is refused; one that matches goes through.
    r = c.post(f'/api/checks/{cid}/marks', json={'marks': [
        {'person_id': plt_leave, 'result': 'accounted', 'seen_result': 'pending'},
        {'person_id': sq_noform, 'result': 'accounted', 'seen_result': 'unreached'}]})
    got = r.get_json()
    assert r.status_code == 409 and got['error'] == 'mark_changed', got
    assert [(e['person_id'], e['result'], e['note']) for e in got['entries']] == [(plt_leave, 'help', 'flat tire')]
    assert 'NEEDS ASSISTANCE 1' in got['report'], got['report']
    body = {e['person_id']: e for e in c.get(f'/api/checks/{cid}').get_json()['entries']}
    assert body[plt_leave]['result'] == 'help' and body[sq_noform]['result'] == 'unreached'
    assert c.post(f'/api/checks/{cid}/marks', json={'marks': [
        {'person_id': plt_leave, 'result': 'help', 'seen_result': 'nope'}]}).status_code == 400
    assert c.post(f'/api/checks/{cid}/marks', json={'marks': [
        {'person_id': plt_leave, 'result': 'help', 'note': 'flat tire', 'seen_result': 'help'}]}).status_code == 200
    # An Undo names the exact mark it takes back. Another leader's newer mark
    # with the same result (a better note) is not that mark, so it stays.
    mine = {e['person_id']: e for e in c.get(f'/api/checks/{cid}').get_json()['entries']}
    undo = [{'person_id': p, 'result': 'pending', 'seen_result': mine[p]['result'],
             'seen_marked_by': mine[p]['marked_by'], 'seen_marked_at': mine[p]['marked_at']}
            for p in (plt_leave, sq_noform)]
    assert client_as(OWNER).post(f'/api/checks/{cid}/marks', json={'marks': [
        {'person_id': plt_leave, 'result': 'help', 'note': 'tow truck coming'}]}).status_code == 200
    r = c.post(f'/api/checks/{cid}/marks', json={'marks': undo})
    got = r.get_json()
    assert r.status_code == 409 and got['error'] == 'mark_changed', got
    assert [(e['person_id'], e['note']) for e in got['entries']] == [(plt_leave, 'tow truck coming')], got
    body = {e['person_id']: e for e in c.get(f'/api/checks/{cid}').get_json()['entries']}
    assert body[plt_leave]['note'] == 'tow truck coming' and body[sq_noform]['result'] == 'unreached'
    # The same marker a second later is a newer mark too; the exact one goes back.
    now = body[plt_leave]
    exact = {'person_id': plt_leave, 'result': 'help', 'note': 'flat tire', 'seen_result': 'help',
             'seen_marked_by': now['marked_by'], 'seen_marked_at': now['marked_at']}
    assert c.post(f'/api/checks/{cid}/marks', json={'marks': [
        dict(exact, seen_marked_at='2026-01-01 00:00:00')]}).status_code == 409
    assert c.post(f'/api/checks/{cid}/marks', json={'marks': [dict(exact, seen_marked_at=5)]}).status_code == 400
    assert c.post(f'/api/checks/{cid}/marks', json={'marks': [exact]}).status_code == 200
    # Clearing takes the method, note and marker away.
    r = c.post(f'/api/checks/{cid}/marks', json={'marks': [{'person_id': sq_noform, 'result': 'pending', 'note': 'x'}]})
    e = r.get_json()['entries'][0]
    assert (e['result'], e['method'], e['note'], e['marked_by'], e['marked_at']) == ('pending', '', '', '', '')

    # Daily status is untouched by any of it.
    rows = {r['id']: r for r in sql('SELECT id, status, present_date FROM personnel WHERE id = ANY(%s)',
                                    ([plt_leave, sq_noform, plt_present],))}
    assert rows[plt_leave]['status'] == 'leave' and rows[sq_noform]['present_date'] == ''

    # The roster moves under an open check: a newcomer appears, an unmarked
    # leaver goes, a marked one stays.
    newbie = person('Newbie', SQUAD)
    gone_marked = plt_present
    sql('DELETE FROM personnel WHERE id = ANY(%s)', ([sq_noform, gone_marked],))
    body = c.get(f'/api/checks/{cid}').get_json()
    ids = {e['person_id'] for e in body['entries']}
    assert newbie in ids and sq_noform not in ids and gone_marked in ids, ids
    sql("UPDATE personnel SET rank = 'SGT' WHERE id = %s", (newbie,))
    body = c.get(f'/api/checks/{cid}').get_json()
    assert {e['person_id']: e['rank'] for e in body['entries']}[newbie] == 'SGT'

    # Another tenant cannot see it at all.
    o = client_as(OUTSIDER)
    assert o.get(f'/api/checks/{cid}').status_code == 404
    assert o.post(f'/api/checks/{cid}/marks', json={'marks': [{'person_id': newbie, 'result': 'accounted'}]}).status_code == 404
    assert o.post(f'/api/checks/{cid}/close').status_code == 404
    assert o.get(f'/api/checks?unit={T["child"]}').status_code == 403

    # Close: frozen, reported, history.
    c = client_as(LEADER2)
    r = c.post(f'/api/checks/{cid}/close')
    assert r.status_code == 200, r.get_json()
    got = r.get_json()
    assert got['check']['open'] is False and got['check']['closed_by'] == 'chkplt2'
    assert got['check']['can_delete'] is False          # not the starter, not an owner
    assert 'Closed ' in got['report'] and 'NEEDS ASSISTANCE 1' in got['report'], got['report']
    assert c.post(f'/api/checks/{cid}/close').status_code == 409
    r = c.post(f'/api/checks/{cid}/marks', json={'marks': [{'person_id': newbie, 'result': 'accounted'}]})
    assert r.status_code == 409 and r.get_json()['error'] == 'check_closed'
    late = person('Late', T['child'])
    body = c.get(f'/api/checks/{cid}').get_json()
    assert late not in {e['person_id'] for e in body['entries']}
    assert all(e['present_today'] is False for e in body['entries'])
    lst = c.get(f'/api/checks?unit={T["child"]}').get_json()
    assert lst['open'] == [] and [x['id'] for x in lst['history']] == [cid]
    assert c.delete(f'/api/checks/{cid}').status_code == 403

    # With it closed a new one may start, from the top this time.
    r = client_as(OWNER).post('/api/checks', json={'unit_id': T['root']})
    assert r.status_code == 201
    cid2 = r.get_json()['check']['id']
    body = client_as(OWNER).get(f'/api/checks/{cid2}').get_json()
    assert 'BY UNIT' in body['report'] and '2nd Platoon' in body['report'], body['report']
    lst = client_as(SQUADLDR).get(f'/api/checks?unit={SQUAD}').get_json()
    assert [x['id'] for x in lst['open']] == [cid2]

    # The starter (or an owner) deletes.
    assert client_as(OWNER).delete(f'/api/checks/{cid}').status_code == 200
    assert client_as(OWNER).delete(f'/api/checks/{cid2}').status_code == 200
    assert sql('SELECT count(*) AS n FROM accountability_entries')[0]['n'] == 0

    actions = {r['action'] for r in sql('SELECT action FROM audit_log WHERE root_id = %s', (T['root'],))}
    assert {'CHECK_START', 'CHECK_MARK', 'CHECK_CLOSE', 'CHECK_DELETE'} <= actions, actions


def check_carry_rule():
    """Which other check a mark also answers for."""
    def e(result, by='', at='', method='', note=''):
        return {'result': result, 'method': method, 'note': note, 'marked_by': by, 'marked_at': at}
    blank, ok = e('pending'), e('accounted', 'a', '1')
    theirs, helped, tried = e('accounted', 'b', '2'), e('help', 'b', '2'), e('unreached', 'b', '2')
    # News travels: a first answer, reached after all, needs help after all.
    for other, result in ((blank, 'accounted'), (blank, 'unreached'), (blank, 'help'), (tried, 'accounted'),
                          (tried, 'help'), (theirs, 'help')):
        assert fa.carries(e('pending', 'x'), other, result), (other, result)
    # Another leader's own answer does not give way to a weaker one, and
    # clearing a mark never clears a different one.
    for other, result in ((helped, 'accounted'), (helped, 'unreached'), (helped, 'pending'), (theirs, 'accounted'),
                          (theirs, 'unreached'), (theirs, 'pending'), (tried, 'unreached'), (tried, 'pending')):
        assert not fa.carries(ok, other, result), (other, result)
    # The very same mark on both follows any change, an Undo included.
    for result in fa.RESULTS:
        assert fa.carries(ok, dict(ok), result) and fa.carries(blank, dict(blank), result), result


def check_own_checks():
    """A platoon runs its own check while the company's is open, and a squad
    its own inside that. Marks are shared; closing one leaves the others."""
    hq, plt, plt2, early, sq = (person('Ownhq', T['root']), person('Ownplt', T['child']),
                                person('Ownpltb', T['child']), person('Ownearly', T['child']),
                                person('Ownsq', SQUAD))

    def start(user, unit, title):
        r = client_as(user).post('/api/checks', json={'unit_id': unit, 'title': title})
        assert r.status_code == 201, r.get_json()
        return r.get_json()['check']['id']

    def results(cid, *pids):
        by = {e['person_id']: e for e in client_as(OWNER).get(f'/api/checks/{cid}').get_json()['entries']}
        return [by[p]['result'] if p in by else None for p in pids]

    def mark(user, cid, pid, result, **kw):
        r = client_as(user).post(f'/api/checks/{cid}/marks',
                                 json={'marks': [dict({'person_id': pid, 'result': result}, **kw)]})
        assert r.status_code == 200, r.get_json()
        return r.get_json()

    co = start(OWNER, T['root'], 'Company')
    mark(OWNER, co, plt2, 'accounted', method='phone')
    mark(OWNER, co, early, 'help', note='hospital')
    own = start(LEADER, T['child'], 'Platoon')
    sqd = start(SQUADLDR, SQUAD, 'Squad')
    assert client_as(OWNER).post('/api/checks', json={'unit_id': T['root']}).status_code == 409
    # Its own count, starting from nobody: the company's earlier answer is not
    # this check's, and only its own people are on it.
    assert results(own, plt, plt2, sq, hq) == ['pending', 'pending', 'pending', None]

    # The unit's own check first, then above it nearest first, then below.
    def opened(user, unit):
        return [(c['id'], c['scope']) for c in client_as(user).get(f'/api/checks?unit={unit}').get_json()['open']]
    assert opened(LEADER, T['child']) == [(own, 'own'), (co, 'above'), (sqd, 'below')]
    assert opened(SQUADLDR, SQUAD) == [(sqd, 'own'), (own, 'above'), (co, 'above')]
    assert opened(OWNER, T['root']) == [(co, 'own'), (own, 'below'), (sqd, 'below')]
    also = client_as(SQUADLDR).get(f'/api/checks/{co}').get_json()['also_open']
    assert [(c['id'], c['unit_name'], c['title']) for c in also] == \
        [(own, '2nd Platoon', 'Platoon'), (sqd, '1st Squad', 'Squad')], also

    # A mark on any of them reaches the rest, whole; Undo takes it back.
    mark(SQUADLDR, sqd, sq, 'accounted', method='text', note='at home')
    assert results(co, sq) == results(own, sq) == results(sqd, sq) == ['accounted']
    e = next(e for e in client_as(OWNER).get(f'/api/checks/{co}').get_json()['entries'] if e['person_id'] == sq)
    assert (e['method'], e['note'], e['marked_by']) == ('text', 'at home', 'chksquad'), e
    mark(SQUADLDR, sqd, sq, 'pending')
    assert results(co, sq) == results(own, sq) == results(sqd, sq) == ['pending']
    mark(OWNER, co, sq, 'unreached')                        # downwards too
    assert results(own, sq) == results(sqd, sq) == ['unreached']
    # An answer already on the company's check is not cleared by the platoon's.
    mark(LEADER, own, plt2, 'accounted', method='in_person')
    mark(LEADER, own, plt2, 'pending')
    assert results(co, plt2) == ['accounted'] and results(own, plt2) == ['pending']
    # Help reaches a check that had them accounted for. From then on it is one
    # mark on both, so sorting it out on either sorts it out on both.
    mark(LEADER, own, plt2, 'help', note='ride')
    assert results(co, plt2) == ['help']
    mark(LEADER, own, plt2, 'accounted', note='ride came')
    assert results(co, plt2) == ['accounted']
    # Help the company's check recorded by itself is not cleared from below.
    mark(LEADER, own, early, 'accounted', method='text')
    assert results(co, early) == ['help'] and results(own, early) == ['accounted']
    # A tap on the other check that has not seen a shared mark is refused.
    r = client_as(OWNER).post(f'/api/checks/{co}/marks', json={'marks': [
        {'person_id': sq, 'result': 'accounted', 'seen_result': 'pending'}]})
    assert r.status_code == 409 and r.get_json()['error'] == 'mark_changed'

    # A newcomer the company's check has not listed yet is not lost to it.
    new = person('Ownnew', T['child'])
    assert client_as(LEADER).get(f'/api/checks/{own}').status_code == 200
    assert not sql('SELECT 1 FROM accountability_entries WHERE check_id = %s AND person_id = %s', (co, new))
    mark(LEADER, own, new, 'accounted')
    assert results(co, new) == ['accounted']
    assert not sql('SELECT 1 FROM accountability_entries WHERE check_id = %s AND person_id = %s', (sqd, new))
    # Someone outside the platoon stays off its check.
    mark(OWNER, co, hq, 'accounted')
    assert results(own, hq) == [None]

    # Closing the platoon's freezes it and leaves the company's running.
    assert client_as(LEADER).post(f'/api/checks/{own}/close').status_code == 200
    assert client_as(LEADER).get(f'/api/checks/{own}').get_json()['also_open'] == []
    mark(OWNER, co, plt, 'accounted')
    assert results(own, plt) == ['pending'] and results(co, plt) == ['accounted']
    assert client_as(LEADER).post(f'/api/checks/{own}/marks', json={'marks': [
        {'person_id': plt, 'result': 'accounted'}]}).status_code == 409
    for cid in (co, own, sqd):
        assert client_as(OWNER).delete(f'/api/checks/{cid}').status_code == 200


def check_two_checks_at_once():
    """Leaders marking the same people on different checks, both ways round,
    while others read: every request is answered, none with a deadlock."""
    import threading
    pids = [person(f'Race{i}', T['child']) for i in range(12)]
    co = client_as(OWNER).post('/api/checks', json={'unit_id': T['root']}).get_json()['check']['id']
    own = client_as(OWNER).post('/api/checks', json={'unit_id': T['child']}).get_json()['check']['id']
    codes, lock = [], threading.Lock()

    def work(cid, order, result):
        c = server.app.test_client()
        for _ in range(6):
            r = c.post(f'/api/checks/{cid}/marks', json={'marks': [{'person_id': p, 'result': result} for p in order]})
            g = c.get(f'/api/checks/{own if cid == co else co}')
            with lock:
                codes.extend((r.status_code, g.status_code))

    threads = [threading.Thread(target=work, args=a) for a in (
        (co, pids, 'accounted'), (own, pids[::-1], 'help'), (co, pids[::-1], 'unreached'), (own, pids, 'accounted'))]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert len(codes) == 48 and set(codes) == {200}, codes
    for cid in (co, own):
        assert client_as(OWNER).delete(f'/api/checks/{cid}').status_code == 200


def check_lock_order():
    """A mark takes the other check's people in person order, whether their
    snapshot there is current, out of date or missing: taking a later one first
    is a deadlock with whoever is marking on that check."""
    import threading
    import time
    first, stale = person('Lockone', T['child']), person('Locktwo', T['child'])
    co = client_as(OWNER).post('/api/checks', json={'unit_id': T['root']}).get_json()['check']['id']
    own = client_as(OWNER).post('/api/checks', json={'unit_id': T['child']}).get_json()['check']['id']
    new = person('Lockthree', T['child'])
    sql("UPDATE personnel SET rank = 'SGT' WHERE id = %s", (stale,))
    c = client_as(OWNER)
    assert c.get(f'/api/checks/{own}').status_code == 200     # only the platoon's check has caught up
    got = []
    other = dbharness.owner_conn()
    try:
        lock = 'SELECT 1 FROM accountability_entries WHERE check_id = %s AND person_id = %s FOR UPDATE'
        other.execute(lock, (co, first))
        t = threading.Thread(target=lambda: got.append(server.app.test_client().post(
            f'/api/checks/{own}/marks',
            json={'marks': [{'person_id': p, 'result': 'accounted'} for p in (new, stale, first)]}).status_code))
        t.start()
        for _ in range(100):       # until it is waiting for the first person
            if sql("SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%%accountability_entries%%'"):
                break
            time.sleep(0.05)
        else:
            raise AssertionError('the mark never waited')
        assert other.execute(lock + ' NOWAIT', (co, stale)).fetchall(), 'took a later person first'
    finally:
        other.rollback()
        other.close()
    t.join(20)
    assert got == [200], got
    by = {e['person_id']: e for e in c.get(f'/api/checks/{co}').get_json()['entries']}
    assert [by[p]['result'] for p in (first, stale, new)] == ['accounted'] * 3, by
    for cid in (co, own):
        assert c.delete(f'/api/checks/{cid}').status_code == 200


def check_backup():
    """Checks ride along in the backup and come back through the person map."""
    p = person('Backup', T['child'])
    c = client_as(OWNER)
    cid = c.post('/api/checks', json={'unit_id': T['child'], 'title': 'Storm'}).get_json()['check']['id']
    c.post(f'/api/checks/{cid}/marks', json={'marks': [{'person_id': p, 'result': 'help', 'method': 'phone',
                                                         'note': 'roof'}]})
    c.post(f'/api/checks/{cid}/close')
    payload = c.get('/api/backup').get_json()
    (exported,) = [x for x in payload['accountability_checks'] if x['title'] == 'Storm']
    assert 'id' not in exported and exported['unit'] == '2ndplatoon'
    assert any(e['person_id'] == p and e['note'] == 'roof' for e in exported['entries'])
    # Junk the file could carry: a bad result, a soldier not in the file.
    exported['entries'].append(dict(exported['entries'][0], result='present'))
    exported['entries'].append(dict(exported['entries'][0], person_id=999999))
    r = c.post('/api/backup/restore', json=payload)
    assert r.status_code == 200, r.get_json()
    lst = c.get(f'/api/checks?unit={T["child"]}').get_json()
    (back,) = [x for x in lst['history'] if x['title'] == 'Storm']
    assert back['counts']['help'] == 1 and back['closed_by'] == 'chkboss', back
    body = c.get(f'/api/checks/{back["id"]}').get_json()
    (e,) = [e for e in body['entries'] if e['result'] == 'help']
    assert e['last'] == 'Backup' and e['note'] == 'roof'
    # Its person_id names the restored soldier, whatever id they got.
    assert sql('SELECT last FROM personnel WHERE id = %s', (e['person_id'],))[0]['last'] == 'Backup'


def check_unit_delete():
    """A deleted unit's records move up to its parent instead of vanishing."""
    sq2 = sql("INSERT INTO units (parent_id, root_id, kind, name, slug) VALUES (%s, %s, 'squad', 'HQ', 'hq-sq') "
              'RETURNING id', (T['child'], T['root']))[0]['id']
    p = person('Mover', sq2)
    c = client_as(LEADER)
    # An open check on the unit blocks deleting it.
    cid = c.post('/api/checks', json={'unit_id': sq2}).get_json()['check']['id']
    sql('UPDATE personnel SET unit_id = %s WHERE id = %s', (T['child'], p))
    assert c.delete(f'/api/units/{sq2}').status_code == 409
    c.post(f'/api/checks/{cid}/close')
    cid2 = c.post('/api/checks', json={'unit_id': T['child']}).get_json()['check']['id']
    sql('UPDATE personnel SET unit_id = %s WHERE id = %s', (sq2, p))
    body = c.get(f'/api/checks/{cid2}').get_json()
    # A child literally named HQ keeps its own BY UNIT line.
    assert body['report'].count('\nHQ ') == 2, body['report']
    c.post(f'/api/checks/{cid2}/marks', json={'marks': [{'person_id': p, 'result': 'accounted'}]})
    sql('UPDATE personnel SET unit_id = %s WHERE id = %s', (T['child'], p))
    # The marked entry keeps unit sq2 (a mover's mark is not re-filed until the next sync)...
    sql('UPDATE accountability_entries SET unit_id = %s WHERE check_id = %s AND person_id = %s', (sq2, cid2, p))
    assert c.delete(f'/api/units/{sq2}').status_code == 200
    # ...and both the closed check and the entry now sit on the platoon.
    assert sql('SELECT unit_id FROM accountability_checks WHERE id = %s', (cid,))[0]['unit_id'] == T['child']
    body = c.get(f'/api/checks/{cid2}').get_json()
    (e,) = [e for e in body['entries'] if e['person_id'] == p]
    assert e['unit_id'] == T['child'] and e['result'] == 'accounted'
    assert body['check']['counts']['total'] == len(body['entries'])
    c.post(f'/api/checks/{cid2}/close')


def check_rls():
    """The two new tables are behind the tenant policy like every other."""
    rows = sql("SELECT tablename FROM pg_policies WHERE policyname = 'tenant' AND schemaname = current_schema() "
               "AND tablename IN ('accountability_checks', 'accountability_entries')")
    assert len(rows) == 2, rows


def main():
    try:
        check_rule()
        check_carry_rule()
        check_flow()
        check_own_checks()
        check_two_checks_at_once()
        check_lock_order()
        check_backup()
        check_unit_delete()
        check_rls()
        print('ok')
    finally:
        dbharness.teardown(_schema)


if __name__ == '__main__':
    main()
