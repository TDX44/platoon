"""Quick mark — run with: python tests/test_quick_mark.py

POST /api/checks/<id>/read-list reads a pasted list, or a photo of one, through
Claude (stubbed here as server._ask_claude) into who on a full accountability
check it accounts for. It writes nothing, sends only the caller's own people,
and is off wherever quick add is. The rule that matters is quick_mark's: a name
that is not clearly one person's is handed back, never marked.
"""
import base64
import json
import os
import sys
from urllib.error import URLError

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(_HERE))
sys.path.insert(0, _HERE)
import dbharness  # noqa: E402
_schema = dbharness.setup()

import quick_mark  # noqa: E402
import server  # noqa: E402

JPEG = base64.b64encode(b'\xff\xd8\xff\xe0' + b'x' * 50).decode()

PEOPLE = [dict(person_id=i, rank=r, last=l, first=f) for i, r, l, f in [
    (1, 'SGT', 'Smith', 'John'), (2, 'SPC', 'Smith', 'Jane'), (3, 'SFC', 'Johnson', 'Amy'),
    (4, 'PFC', 'De La Cruz', 'Luis'), (5, 'SSG', 'Smith-Jones', 'Bo'), (6, 'CPT', 'Brown', 'Al'),
    (7, 'PV2', 'Braun', 'Al'), (8, 'SPC', 'Li', 'Wei'), (9, 'SGT', "O'Brien", 'Pat'),
    (10, 'SGT', 'James', 'Thomas'), (11, 'SPC', 'Thomas', 'Rae')]]


def reply(accounted=(), not_marked=(), stop='end_turn'):
    body = {'accounted': [{'id': i, 'written': w} for i, w in accounted],
            'not_marked': [{'id': i, 'written': w, 'why': y} for i, w, y in not_marked]}
    return {'stop_reason': stop, 'content': [{'type': 'thinking', 'thinking': ''},
                                             {'type': 'text', 'text': json.dumps(body)}],
            'usage': {'input_tokens': 1, 'output_tokens': 1}}


def check_rule():
    def read(*accounted, not_marked=()):
        got = quick_mark.read_matches(reply(accounted, not_marked), PEOPLE)
        return [m['person_id'] for m in got['matched']], got['check']

    # Clearly one person's name, however it is written.
    for pid, written in [(1, 'SGT Smith'), (1, 'Smith, John'), (2, 'Jane Smith'), (2, 'Smith Ja'), (3, 'Jonson'),
                         (3, 'Sergeant First Class Johnson'), (4, 'delacruz'), (4, 'Cruz, L'), (5, 'Smith-Jones'),
                         (6, 'Brown'), (7, 'Braun'), (8, 'li'), (9, 'obrien'), (9, 'O\u2019Brien'),
                         (10, 'Thomas James'), (11, 'Thomas')]:
        assert read((pid, written)) == ([pid], []), written

    # Not clear enough to report somebody accounted for.
    for pid, written, why in [
            (1, 'Smith', 'ambiguous'), (1, 'Smith J', 'ambiguous'), (1, 'Robert Smith', 'unsure'),
            (3, 'Johnson, Bob', 'unsure'), (3, 'Amy', 'unsure'), (7, 'Brown', 'unsure'), (3, 'Smith', 'unsure'),
            (11, 'Thomas James', 'unsure'), (3, '', 'unsure')]:
        matched, check = read((pid, written))
        assert matched == [] and check[0]['why'] == why and pid in check[0]['candidates'], (written, matched, check)
    assert set(read((1, 'Smith'))[1][0]['candidates']) >= {1, 2}

    # An id that was never sent is nobody; a repeat is one mark.
    matched, check = read((99, 'Ghost'), (True, 'Li'), (8, 'Li'), (8, 'Li'))
    assert matched == [8] and [c['why'] for c in check] == ['no_match', 'no_match'], (matched, check)

    # The list contradicting itself about somebody marks nobody, and a name the
    # list says is not accounted for is offered to nobody.
    matched, check = read((8, 'Li'), not_marked=[(8, 'Li - no contact', 'not_accounted'), (None, 'Smth', 'unreadable')])
    assert matched == [] and check[0]['candidates'] == [] and check[1]['why'] == 'unreadable', check

    # "No match" beside a near miss is a question, not a no.
    _, check = read(not_marked=[(None, 'Jhonson', 'no_match'), (None, 'Stranger', 'no_match')])
    assert [(c['why'], c['candidates']) for c in check] == [('unsure', [3]), ('no_match', [])], check

    # No usable answer is not "nobody on the list".
    for bad in (reply([(8, 'Li')], stop='refusal'), reply([(8, 'Li')], stop='max_tokens'),
                reply([(8, 'Li')], stop='schema_enforcement_failed'), {'stop_reason': 'end_turn', 'content': []},
                {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': '{"accounted": ['}]},
                {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': '[]'}]}, 'x', None):
        assert quick_mark.read_matches(bad, PEOPLE) is None, bad
    # Junk inside a usable one is skipped.
    junk = {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': json.dumps(
        {'accounted': ['x', {'id': '8', 'written': 'Li'}, {'id': 8, 'written': 5}], 'not_marked': {'a': 1}})}]}
    got = quick_mark.read_matches(junk, PEOPLE)
    assert got['matched'] == [], got

    body = quick_mark.build_request('Li', JPEG, PEOPLE)
    kinds = [c['type'] for c in body['messages'][0]['content']]
    assert kinds == ['image', 'text'] and '8: SPC Li, Wei' in body['messages'][0]['content'][1]['text']
    assert 'tool_choice' not in body and body['output_config']['format']['type'] == 'json_schema'


T = dbharness.make_tree('Mark Co')
OTHER = dbharness.make_tree('Mark Other Co')
OWNER = dbharness.make_user(T['root'], 'owner', 'markboss')
LEADER = dbharness.make_user(T['child'], 'leader', 'marksarge')
STRANGER = dbharness.make_user(OTHER['root'], 'owner', 'markother')
SENT = []


def sql(query, args=()):
    conn = dbharness.owner_conn()
    try:
        cur = conn.execute(query, args)
        rows = cur.fetchall() if cur.description else None
        conn.commit()
        return rows
    finally:
        conn.close()


def person(last, unit_id, root_id):
    return sql('INSERT INTO personnel (rank, last, first, unit_id, root_id) VALUES (%s, %s, %s, %s, %s) RETURNING id',
               ('SPC', last, 'Xavier', unit_id, root_id))[0]['id']


def answer(rep):
    def fake(body, timeout=None, beta=''):
        SENT.append(body)
        return rep
    server._ask_claude = fake


def check_route():
    client = server.app.test_client()
    mine, hq = person('Boundy', T['child'], T['root']), person('Headquarters', T['root'], T['root'])
    server.ANTHROPIC_API_KEY, server.QUICK_ADD_ROOTS = 'sk-test', frozenset({T['root'], OTHER['root']})
    dbharness.as_user(OWNER)
    cid = client.post('/api/checks', json={'unit_id': T['root']}).get_json()['check']['id']
    url = f'/api/checks/{cid}/read-list'

    def post(**body):
        server._QUICK_ADD_LAST.clear()
        return client.post(url, json=body)

    answer(reply([(mine, 'Boundy'), (hq, 'Headquarters')]))
    # Off with quick add; another tenant's check is not there.
    server.QUICK_ADD_ROOTS = frozenset({OTHER['root']})
    assert post(text='Boundy').status_code == 404
    server.QUICK_ADD_ROOTS = frozenset({T['root'], OTHER['root']})
    dbharness.as_user(STRANGER)
    assert post(text='Boundy').status_code == 404
    assert not SENT, 'nothing may reach Claude before the gates'

    # What it will take.
    dbharness.as_user(OWNER)
    for body in ({}, {'text': '  '}, {'text': 5}, {'text': 'x' * (quick_mark.MAX_TEXT + 1)}, {'image': 'not base64!'},
                 {'image': base64.b64encode(b'<svg/>').decode()}, {'image': 7}, {'image': ['x']}):
        assert post(**body).status_code == 400, body
    assert client.post(url, json=['x']).status_code == 400
    assert post(image='A' * (quick_mark.MAX_IMAGE_BYTES * 4 // 3 + 60000)).status_code == 413
    assert not SENT

    r = post(text='Boundy\nHeadquarters', image=JPEG)
    assert r.status_code == 200, r.get_json()
    assert {m['person_id'] for m in r.get_json()['matched']} == {mine, hq}, r.get_json()
    # It read; it marked nobody.
    assert sql("SELECT count(*) AS n FROM accountability_entries WHERE result != 'pending'")[0]['n'] == 0

    # A leader below the check's unit sends, and gets back, only their own.
    SENT.clear()
    dbharness.as_user(LEADER)
    got = post(text='Boundy, Headquarters').get_json()
    assert [m['person_id'] for m in got['matched']] == [mine] and got['check'][0]['why'] == 'no_match', got
    assert 'Headquarters, Xavier' not in json.dumps(SENT[0]), SENT[0]

    # A double tap is one call.
    SENT.clear()
    assert post(text='Boundy').status_code == 200
    assert client.post(url, json={'text': 'Boundy'}).status_code == 429 and len(SENT) == 1

    # No answer is said so, never shown as an empty list.
    for rep in (reply(stop='refusal'), {'content': 3, 'usage': 'x'}, ['x']):
        answer(rep)
        assert post(text='Boundy').status_code == 503, rep
    for exc, words in ((URLError('no route'), 'reach'), (TimeoutError(), 'too long'), (URLError(TimeoutError()), 'too long')):
        def down(body, exc=exc, **kw):
            raise exc
        server._ask_claude = down
        r = post(text='Boundy')
        assert r.status_code == 503 and words in r.get_json()['error'], r.get_json()

    dbharness.as_user(OWNER)
    assert client.post(f'/api/checks/{cid}/close').status_code == 200
    assert post(text='Boundy').status_code == 409


def main():
    try:
        check_rule()
        check_route()
        print('ok')
    finally:
        dbharness.teardown(_schema)


if __name__ == '__main__':
    main()
