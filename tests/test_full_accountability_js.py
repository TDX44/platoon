"""The full accountability page's pure helpers, lifted out of index.html and run under node.

The server owns the rules of a 100% check (who is on it, the counts, the report
text). What the page decides for itself is how a list of entries is filtered,
grouped by sub-unit in tree order, ranked within a group, and drawn — and that
every server string (names, notes, titles, unit names, who marked) reaches the
page escaped, and that only numbers ever reach an onclick.

Run with: python tests/test_full_accountability_js.py
"""
import json
import os
import re
import shutil
import subprocess
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INDEX = os.path.join(ROOT, 'index.html')


def entry(pid, rank, last, unit, unit_name, result='pending', **kw):
    e = {'person_id': pid, 'unit_id': unit, 'unit_name': unit_name, 'rank': rank,
         'last': last, 'first': 'A', 'status': 'present', 'from_date': '', 'to_date': '',
         'detail': '', 'result': result, 'method': '', 'note': '', 'marked_by': '',
         'marked_at': '', 'present_today': False}
    e.update(kw)
    return e


# Tree: 1 HQ (company) -> 2 1st PLT, 3 2nd PLT; 2 -> 4 1st SQD.
ORDER = [[1, 0], [2, 1], [4, 2], [3, 3]]
ENTRIES = [
    entry(10, 'SPC', 'Zed', 3, '2nd PLT'),
    entry(11, 'SGT', 'Yan', 2, '1st PLT', 'accounted', method='phone', marked_by='jsmith',
          marked_at='2026-12-27 14:05:00'),
    entry(12, 'PFC', 'Xu', 2, '1st PLT', 'unreached', note='tried 1400'),
    entry(13, 'SFC', 'Wolf', 2, '1st PLT', 'help', method='phone', note='flat tire in Waco'),
    entry(14, '1SG', 'Vance', 1, 'B Co'),
    entry(15, 'CPL', 'Ute', 4, '1st SQD', status='leave', from_date='2026-12-20',
          to_date='2027-01-03', detail='Dallas'),
    entry(16, 'SPC', 'Tan', 99, 'Moved Unit', present_today=True),
]

HOSTILE = [entry('1);alert(1);//', '<b>SGT</b>', '<img src=x onerror=alert(2)>', 2,
                 '<script>x</script>', 'help', note='"><img src=y>', marked_by='<i>me</i>',
                 detail='<u>d</u>', status='<svg>')]

SUMMARY = {'id': 7, 'unit_id': 3, 'unit_name': 'B Co', 'title': 'Holiday block leave',
           'started_by': 'jsmith', 'started_at': '2026-12-27 14:00:00', 'closed_by': '',
           'closed_at': '', 'open': True,
           'counts': {'total': 120, 'accounted': 81, 'help': 1, 'unreached': 2, 'pending': 36},
           'can_close': True, 'can_delete': True}
HOSTILE_SUMMARY = dict(SUMMARY, id='7);alert(3);//', title='<img src=z>', unit_name='<b>U</b>',
                       started_by='<i>x</i>')

DRIVER = r'''
const order = new Map(ORDER);
const entryOf = pid => ENTRIES.find(e => e.person_id === pid);
const HOSTILE_PENDING = Object.assign({}, HOSTILE[0], { result: 'pending', unit_name: '<script>x</script>' });
const ids = groups => groups.map(g => [g.unit_id, g.entries.map(e => e.person_id)]);
console.log(JSON.stringify({
  stamp: fullAccStamp('2026-12-27 14:05:00'),
  stampBad: fullAccStamp('nonsense'),
  tally: fullAccTally(SUMMARY.counts),
  tallyJunk: fullAccTally({ total: '<b>', accounted: -3, help: 'x' }),
  counts: fullAccFilterCounts(ENTRIES),
  groupsAll: ids(fullAccGroups(ENTRIES, 'all', '', order)),
  groupsTodo: ids(fullAccGroups(ENTRIES, 'todo', '', order)),
  groupsHelp: ids(fullAccGroups(ENTRIES, 'help', '', order)),
  groupsAcc: ids(fullAccGroups(ENTRIES, 'accounted', '', order)),
  groupsQuery: ids(fullAccGroups(ENTRIES, 'all', 'waco', order)),
  groupsQueryUnit: ids(fullAccGroups(ENTRIES, 'all', '1st sqd', order)),
  rowsOpen: fullAccRowsHtml(ENTRIES, 'all', '', { order, open: true, sending: new Set([10]) }),
  rowsTodo: fullAccRowsHtml(ENTRIES, 'todo', '', { order, open: true }),
  rowsQueryElsewhere: fullAccRowsHtml(ENTRIES, 'todo', 'yan', { order, open: true }),
  countOf: fullAccCountOf(ENTRIES),
  progressOwn: fullAccProgressHtml(SUMMARY, fullAccCountOf(ENTRIES)),
  rowsClosed: fullAccRowsHtml(ENTRIES, 'all', '', { order, open: false }),
  rowsEmptyTodo: fullAccRowsHtml(ENTRIES.filter(e => e.result === 'accounted'), 'todo', '', { order, open: true }),
  rowsEmptyQuery: fullAccRowsHtml(ENTRIES, 'all', 'nobody-by-this-name', { order, open: true }),
  rowsHostile: fullAccRowsHtml(HOSTILE, 'all', '', { order, open: true }),
  progress: fullAccProgressHtml(SUMMARY),
  progressDone: fullAccProgressHtml(Object.assign({}, SUMMARY, { counts: { total: 3, accounted: 2, help: 1, unreached: 0, pending: 0 } })),
  summary: fullAccSummaryHtml(SUMMARY),
  summaryHostile: fullAccSummaryHtml(HOSTILE_SUMMARY),
  banner: fullAccBannerHtml([SUMMARY]),
  bannerTwo: fullAccBannerHtml([Object.assign({}, SUMMARY, { scope: 'own' }), Object.assign({}, SUMMARY, { id: 8, scope: 'above' })]),
  bannerNone: fullAccBannerHtml([]),
  bannerBelow: fullAccBannerHtml([Object.assign({}, SUMMARY, { scope: 'below' })]),
  bannerBelowTwo: fullAccBannerHtml([8, 9].map(id => Object.assign({}, SUMMARY, { id, scope: 'below' }))),
  bannerBelowHostile: fullAccBannerHtml([Object.assign({}, HOSTILE_SUMMARY, { scope: 'below' })]),
  mine: [['own', 'above', 'below'], ['above', 'above', 'below'], ['below', 'below'], []].map(l => {
    const c = fullAccMine(l.map((scope, i) => ({ id: i + 1, scope }))); return c && c.id; }),
  alsoNone: fullAccAlsoHtml([], null) + fullAccAlsoHtml(undefined),
  alsoAbove: fullAccAlsoHtml([{ id: 9, unit_id: 5, unit_name: '1st PLT', title: '' }]),
  alsoStart: fullAccAlsoHtml([], { id: 5, label: '1st PLT' }),
  alsoOwn: fullAccAlsoHtml([{ id: 9, unit_id: 5, unit_name: '1st PLT', title: 'Storm' }, { id: 10, unit_id: 6, unit_name: '1st SQD', title: '' }], { id: 5, label: '1st PLT' }),
  alsoHostile: fullAccAlsoHtml([{ id: '1);alert(1);//', unit_id: 5, unit_name: '<img src=x>', title: '<b>x</b>' }], { id: 5, label: '<script>x</script>' }),
  bannerHostile: fullAccBannerHtml([HOSTILE_SUMMARY]),
  qmSort: (s => [s.mark, s.already, s.help].map(l => l.map(e => e.person_id)).concat(s.gone))(
    quickMarkSort([10, 11, 12, 13, 999], entryOf)),
  qmDone: quickMarkResultHtml({ matched: [10, 11, 12, 13], saved: [12, 10], already: [11], check: [
    { written: 'Zedd, B', why: 'unsure', candidates: [10] },
    { written: 'Vance?', why: 'ambiguous', candidates: [14, 13, 11] },
    { written: 'Nobody', why: 'no_match', candidates: [] }] }, entryOf, true),
  qmFailed: quickMarkResultHtml({ matched: [10, 14], saved: [], check: [], failed: true }, entryOf, false),
  qmNone: quickMarkResultHtml({ matched: [], saved: [], check: [] }, entryOf, false),
  qmUndone: quickMarkResultHtml({ matched: [10], saved: [10], check: [], undone: true }, entryOf, false),
  qmHostile: quickMarkResultHtml({ matched: ['1);alert(1);//'], saved: ['1);alert(1);//'], check: [
    { written: '<img src=x>', why: '<b>x</b>', candidates: ['1);alert(1);//'] }] }, () => HOSTILE_PENDING, true),
  homeQuiet: homeStatusHtml({ id: 1 }, 10, { present: 5, unaccounted: 2 }, 'Sunday 27 Dec'),
  homeLive: homeStatusHtml({ id: 1 }, 10, { present: 5, unaccounted: 2 }, 'Sunday 27 Dec', SUMMARY),
  homeLiveHostile: homeStatusHtml({ id: 1 }, 10, null, 'x', { counts: { total: '<b>', accounted: '1);alert(4)' } }),
}));
'''


def extract(source, pattern, what):
    m = re.search(pattern, source, re.S)
    assert m, f'could not find {what} in index.html — was it renamed or removed?'
    return m.group(0)


def fn(src, name):
    return extract(src, r'function ' + name + r'\(.*?\n\}', name + '()')


def const(src, name):
    return extract(src, r'const ' + name + r' = .*?;\n', name)


def render(src, node):
    parts = [
        'const ORDER = ' + json.dumps(ORDER) + ';',
        'const ENTRIES = ' + json.dumps(ENTRIES) + ';',
        'const HOSTILE = ' + json.dumps(HOSTILE) + ';',
        'const SUMMARY = ' + json.dumps(SUMMARY) + ';',
        'const HOSTILE_SUMMARY = ' + json.dumps(HOSTILE_SUMMARY) + ';',
        extract(src, r'const RANK_ORDER = \[.*?\];', 'RANK_ORDER'),
        const(src, 'MONTHS_UPPER'),
        extract(src, r'const STATUS_LABELS = \{.*?\};', 'STATUS_LABELS'),
        const(src, 'FULLACC_RESULTS'),
        const(src, 'FULLACC_METHODS'),
        const(src, 'FULLACC_FILTERS'),
        extract(src, r'const QUICK_MARK_WHY = \{.*?\};', 'QUICK_MARK_WHY'),
        extract(src, r'const FULLACC_EMPTY = \{.*?\};', 'FULLACC_EMPTY'),
    ]
    for name in ('escapeHtml', 'rankSort', 'formatDateShort', 'isKnownStatus', 'statusLabel',
                 'statusClass', 'dashPill', 'lastFirst', 'fullAccStamp', 'fullAccTally',
                 'fullAccCountOf', 'fullAccMatches', 'fullAccFilterCounts', 'fullAccGroups', 'fullAccStatusHtml',
                 'fullAccResultHtml', 'fullAccRowHtml', 'fullAccRowsHtml', 'fullAccProgressHtml',
                 'fullAccCheckName', 'fullAccSummaryHtml', 'fullAccMine', 'fullAccBannerHtml', 'fullAccAlsoHtml', 'homeStatusHtml',
                 'quickMarkSort', 'quickMarkNames', 'quickMarkResultHtml'):
        parts.append(fn(src, name))
    parts.append(DRIVER)
    path = os.path.join(tempfile.mkdtemp(), 'fullacc.js')
    with open(path, 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(parts))
    proc = subprocess.run([node, path], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def test_stamp_and_tally(out):
    assert out['stamp'] == '27 Dec 1405', out['stamp']
    assert out['stampBad'] == ''
    # "Accounted for" is accounted + help.
    assert out['tally'] == {'total': 120, 'done': 82, 'help': 1, 'unreached': 2,
                            'pending': 36, 'pct': 68}, out['tally']
    assert out['tallyJunk'] == {'total': 0, 'done': 0, 'help': 0, 'unreached': 0,
                                'pending': 0, 'pct': 0}, out['tallyJunk']


def test_filters_partition_the_list(out):
    c = out['counts']
    assert c == {'todo': 5, 'help': 1, 'accounted': 1, 'all': 7}, c
    assert c['todo'] + c['help'] + c['accounted'] == c['all']
    todo = [pid for _, pids in out['groupsTodo'] for pid in pids]
    assert sorted(todo) == [10, 12, 14, 15, 16], todo  # pending and unreached


def test_groups_follow_the_tree_and_rank(out):
    # HQ first, then 1st PLT, its squad, then 2nd PLT; an unknown unit last.
    assert [g for g, _ in out['groupsAll']] == [1, 2, 4, 3, 99], out['groupsAll']
    # Within 1st PLT: SFC before SGT before PFC (rankSort), not name order.
    assert out['groupsAll'][1][1] == [13, 11, 12], out['groupsAll'][1]
    assert out['groupsHelp'] == [[2, [13]]], out['groupsHelp']
    assert out['groupsAcc'] == [[2, [11]]], out['groupsAcc']
    # Search reads the note and the unit name too.
    assert out['groupsQuery'] == [[2, [13]]], out['groupsQuery']
    assert out['groupsQueryUnit'] == [[4, [15]]], out['groupsQueryUnit']


def test_rows_open(out):
    html = out['rowsOpen']
    # Group heads with the group's own accounted-for count (help counts).
    assert re.search(r'1st PLT</span><span class="fa-group-n">2/3</span>', html), html
    # The one-tap button only where there is something to do, and disabled
    # while that soldier's mark is on its way.
    assert html.count('fullAccQuick(') == 5, html.count('fullAccQuick(')
    assert 'fullAccQuick(13)' not in html and 'fullAccQuick(11)' not in html
    assert re.search(r'fullAccQuick\(10\)" disabled', html), 'a sending row must disable its button'
    assert html.count('fullAccOpenMark(') == 7
    # Context: the absence window in roster dates and its detail; result + how + who.
    assert 'Leave</span><span class="fa-ctx-meta">20DEC&ndash;3JAN &middot; Dallas</span>' in html, html
    assert 'fa-b-accounted">Accounted</span><span class="fa-how">Phone &middot; jsmith 1405</span>' in html, html
    assert 'fa-b-help">Needs help' in html and 'flat tire in Waco' in html
    assert 'fa-b-unreached">Not reached' in html
    # "Present" is a claim that somebody saw them today: only Tan was marked.
    assert html.count('p-present') == 1 and 'marked today' in html, html
    assert html.count('Unaccounted on today&rsquo;s roster') == 5, html
    # The button says what it does, not what the soldier already is.
    assert html.count('>Mark accounted</button>') == 4 and 'Saving&hellip;</button>' in html, html
    # On the To do list "Pending" on every row is noise; "Not reached" is not.
    todo = out['rowsTodo']
    assert 'fa-b-pending' not in todo and 'fa-b-unreached' in todo, todo


def test_rows_closed_take_no_marks(out):
    html = out['rowsClosed']
    assert 'onclick' not in html and '<button' not in html, html
    assert 'Wolf, A' in html
    # A closed check cannot know who was marked that day, so it claims nothing.
    assert 'p-present' not in html and 'today' not in html and 'p-leave' in html, html


def test_empty_states(out):
    assert 'Everyone on your list is accounted for.' in out['rowsEmptyTodo'], out['rowsEmptyTodo']
    assert 'No one matches that search.' in out['rowsEmptyQuery']
    # Looking for someone already marked, on the To do list: they are found.
    q = out['rowsQueryElsewhere']
    assert 'No one in To do matches. 1 match in All.' in q and "fullAccSetFilter('all')" in q, q


def test_server_strings_are_never_code(out):
    for key in ('rowsHostile', 'summaryHostile', 'bannerHostile', 'bannerBelowHostile', 'alsoHostile', 'homeLiveHostile', 'qmHostile'):
        html = out[key]
        for bad in ('<img', '<script', '<b>', '<i>', '<u>', '<svg'):
            assert bad not in html, f'{key}: {bad!r} reached the page: {html}'
    # Every onclick carries a number (or a fixed word), never a server string.
    for key in ('rowsOpen', 'rowsHostile', 'summary', 'summaryHostile', 'banner',
                'bannerHostile', 'bannerBelow', 'alsoStart', 'alsoOwn', 'alsoHostile', 'homeLive', 'qmDone', 'qmHostile', 'qmFailed'):
        for call in re.findall(r'onclick="([^"]*)"', out[key]):
            assert re.fullmatch(r"[A-Za-z]+\((true, )?(\d+|NaN)?(,'\w+')?\)", call), f'{key}: {call}'
        for k in re.findall(r'data-k="([^"]*)"', out[key]):
            assert re.fullmatch(r'[a-z]+-(\d+|NaN)', k), f'{key}: {k}'


def test_progress_summary_banner(out):
    p = out['progress']
    assert '<strong>82</strong> of 120 accounted for' in p, p
    assert 'aria-valuenow="82"' in p and 'width:68%' in p
    assert '1 needs help' in p and '2 not reached' in p and '36 pending' in p
    assert 'home-bar-done' not in p
    d = out['progressDone']
    assert 'Everyone accounted for' in d and 'home-bar-done' in d, d
    # A leader who sees part of a check gets their own people's count first.
    assert out['countOf'] == {'total': 7, 'accounted': 1, 'help': 1, 'unreached': 1, 'pending': 4}, out['countOf']
    o = out['progressOwn']
    assert '<strong>2</strong> of 7 accounted for' in o and 'Whole check (B Co): 82 of 120 accounted for.' in o, o
    s = out['summary']
    assert 'Holiday block leave' in s and 'B Co' in s and 'Started 27 Dec 1400 by jsmith' in s, s
    assert 'fullAccOpenCheck(7)' in s and '38 not accounted for' in s, s
    b = out['banner']
    assert 'Full accountability in progress' in b and '82 of 120 accounted for' in b, b
    assert 'openFullAcc(true, 7)' in b
    # Two cover it: its own is the one to continue.
    assert out['bannerTwo'] == b, out['bannerTwo']
    assert out['bannerNone'] == ''


def test_a_unit_and_its_own_check(out):
    # Its own, else the nearest above; never one that belongs below it.
    assert out['mine'] == [1, 1, None, None], out['mine']
    b = out['bannerBelow']
    assert 'in B Co.' in b and 'openFullAcc()' in b and 'Continue' not in b and '82 of 120' not in b, b
    assert 'in 2 sub-units.' in out['bannerBelowTwo'], out['bannerBelowTwo']
    assert out['alsoNone'] == '', out['alsoNone']
    assert 'Also open: 1st PLT. New marks count on both.' in out['alsoAbove'] and '<button' not in out['alsoAbove']
    assert 'Start a separate check for 1st PLT' in out['alsoStart'] and 'fullAccShowList()' in out['alsoStart']
    o = out['alsoOwn']
    assert 'Also open: 1st PLT (Storm), 1st SQD. New marks count on all of them.' in o, o
    assert 'fullAccOpenCheck(9)' in o and 'Open the 1st PLT check' in o and 'Start a separate' not in o, o


def test_home_card_links_to_it(out):
    q = out['homeQuiet']
    assert "homeGo(1,'fullacc')" in q and 'Full accountability (100% check)' in q, q
    live = out['homeLive']
    assert 'Full accountability in progress' in live and '82 of 120' in live, live


def test_quick_mark(out):
    # Only the unanswered are marked: never over "Needs help", never again over
    # an accounted one, and nobody who has left the check.
    assert out['qmSort'] == [[10, 12], [11], [13], 1], out['qmSort']
    h = out['qmDone']
    assert '2 marked accounted for' in h and 'SPC Zed, A; PFC Xu, A' in h and 'quickMarkUndo()' in h, h
    assert '1 already accounted for:</strong> SGT Yan, A' in h and 'Left as Needs help:</strong> SFC Wolf, A' in h, h
    # What is left to settle: a button for each person it may be who still
    # needs an answer, and none for one who has it or for a name nobody has.
    assert 'Not marked: 3 to check' in h and 'Mark SPC Zed, A' in h and 'quickMarkOne(14)' in h, h
    assert 'quickMarkOne(13)' not in h and 'quickMarkOne(11)' not in h and h.count('quickMarkOne(') == 2, h
    assert 'No one on this check by that name.' in h, h
    # A save that failed never reads as done.
    f = out['qmFailed']
    assert '2 found, not marked yet' in f and 'marked accounted for' not in f and 'quickMarkSave()' in f, f
    assert 'No names could be read' in out['qmNone'], out['qmNone']
    assert 'Undone.' in out['qmUndone'] and 'marked accounted' not in out['qmUndone'], out['qmUndone']


def test_wiring(src):
    """The page is a route, a nav entry, a search result and a More entry."""
    assert "parts[1] === 'full-accountability'" in src
    assert src.count("openFullAcc(false, route.sub)") == 3, 'routeAfterLogin + both popstate branches'
    assert 'data-nav="fullacc"' in src and "c.contains('fullacc-active') ? 'fullacc'" in src
    assert "label: 'Full accountability'" in src
    # The bulk button asks first, so it says what it asked about: a poll behind
    # the question must not turn "still pending" into whatever is there now.
    assert "seen_result: 'pending' }" in fn(src, 'fullAccBulkFormation')
    assert '{ seen_result: e.result, ...m }' in fn(src, 'fullAccSendMarks')
    assert 'fa-bulk quick-add-entry" data-k="list" onclick="openQuickMark()"' in src, 'hidden where Claude is off'
    assert 'quickMarkModal: () => closeQuickMark()' in src
    assert 'fullAccMarkModal: () => closeFullAccMark()' in src
    assert 'html = fullAccBannerHtml(fullAccBannerFor(' in src


def main():
    src = open(INDEX, encoding='utf-8').read()
    node = shutil.which('node')
    assert node, 'node is required to run the frontend rules (it ships with the CI image)'
    out = render(src, node)
    test_stamp_and_tally(out)
    test_filters_partition_the_list(out)
    test_a_unit_and_its_own_check(out)
    test_groups_follow_the_tree_and_rank(out)
    test_rows_open(out)
    test_rows_closed_take_no_marks(out)
    test_empty_states(out)
    test_server_strings_are_never_code(out)
    test_progress_summary_banner(out)
    test_home_card_links_to_it(out)
    test_quick_mark(out)
    test_wiring(src)
    print('ok')


if __name__ == '__main__':
    main()
