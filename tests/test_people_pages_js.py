"""Pure rules behind the people and planning pages, under node.

todayLabel() (nobody marked is Unaccounted, never Present), directoryMatches(),
absenceRange() and rotHolidays() are lifted out of index.html and run here.

Run with: python tests/test_people_pages_js.py
"""
import json
import os
import re
import shutil
import subprocess
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INDEX = os.path.join(ROOT, 'index.html')


def extract(source, pattern, what):
    m = re.search(pattern, source, re.S)
    assert m, f'could not find {what} in the source'
    return m.group(0)


DRIVER = r'''
function getTodayStr() { return '2026-12-27'; }
const MONTHS_UPPER = ['JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','OCT','NOV','DEC'];
const out = {};
out.today = [
  { status: 'present', present_date: '2026-12-27' }, { status: 'present', present_date: '2026-12-26' },
  { status: 'present', present_date: '' }, { status: 'tdy', present_date: '' },
].map(todayLabel);
const p = { rank: 'SFC', last: 'Adams', first: 'Sam', mos: '15T' };
out.match = ['', ' ', 'sfc adams', 'Adams, Sam', 'sam 15t', 'sfc '].map(q => directoryMatches(p, q));
out.miss = ['ssg adams', 'zzz'].map(q => directoryMatches(p, q));
const r = (a, b) => absenceRange({ from_date: a, to_date: b }, '2026');
out.range = [r('2026-03-01', '2026-03-04'), r('2026-12-25', '2027-01-01'), r('2024-05-01', '2024-05-01'),
             r('2026-03-01', ''), r('', '')];
out.holidays = rotHolidays('1/1/2027, 2026-12-25; 11/26/2026  foo');
console.log(JSON.stringify(out));
'''


def main():
    node = shutil.which('node')
    assert node, 'node is required for this test'
    src = open(INDEX, encoding='utf-8').read()
    js = '\n'.join([
        extract(src, r'const STATUS_LABELS = \{.*?\n\};', 'STATUS_LABELS'),
        extract(src, r'function todayLabel\(p\) \{.*?\}\n', 'todayLabel()'),
        *(extract(src, rf'function {fn}\(.*?\n\}}', f'{fn}()') for fn in (
            'isUnaccounted', 'directoryMatches', 'formatDateShort', 'formatDateWithYear',
            'absenceRange', 'rotHolidays')),
        DRIVER,
    ])
    path = os.path.join(tempfile.mkdtemp(), 'people.js')
    with open(path, 'w', encoding='utf-8') as fh:
        fh.write(js)
    proc = subprocess.run([node, path], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr
    out = json.loads(proc.stdout)

    assert out['today'] == ['Present', 'Unaccounted', 'Unaccounted', 'TDY'], out['today']
    assert all(out['match']) and not any(out['miss']), out
    assert out['range'] == ['1MAR – 4MAR', '25DEC2026 – 1JAN2027', '1MAY2024', '1MAR onwards', ''], out['range']
    assert out['holidays'] == ['2027-01-01', '2026-12-25', '2026-11-26', 'foo'], out['holidays']

    # The directory and the soldier page both go through the unaccounted rule.
    rows = extract(src, r'function renderDirectoryRows\(\) \{.*?\n\}', 'renderDirectoryRows()')
    assert 'todayStatusText(r)' in rows, 'the directory shows a stored status as if it were a mark'
    assert "getElementById('directorySearch')" not in rows, 'typing must not rebuild the search box'
    assert 'todayPill(p)' in extract(src, r'function renderSoldierPage\(\) \{.*?\n\}', 'renderSoldierPage()')
    server = open(os.path.join(ROOT, 'server.py'), encoding='utf-8').read()
    directory = extract(server, r'def get_directory\(\):.*?\n\n\n', 'get_directory()')
    assert 'p.present_date' in directory, 'without present_date the directory calls everyone Unaccounted'
    print('ok')


if __name__ == '__main__':
    main()
