"""Regenerate Tests/PlatoonCoreTests/JSExpected.swift from the JS.

Runs index.html's buildReport() and validateField()/normalizeField() under
node, through the harnesses in tests/test_report_js.py and
tests/test_validation.py, and the soldier page's and the date helpers on their
own, and writes their output as Swift literals.

Run from anywhere: python3 mobile/native/PlatoonCore/scripts/gen_js_expected.py
"""
import json, sys, os
ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', '..', '..'))
sys.path.insert(0, os.path.join(ROOT, 'tests'))
sys.path.insert(0, ROOT)
import test_report_js as R
import test_validation as V
src = open(os.path.join(ROOT, 'index.html'), encoding='utf-8').read()

res = {}
detailed = {'format': 'detailed', 'splitLeavePass': False}
res['report'] = R.run([
    ['flat', detailed, []],
    ['tree', detailed, R.GROUPS],
    ['split', {**detailed, 'splitLeavePass': True}, []],
    ['splitTree', {**detailed, 'splitLeavePass': True}, R.GROUPS],
    ['strengthFlat', {**detailed, 'format': 'strength'}, []],
    ['strengthTree', {**detailed, 'format': 'strength'}, R.GROUPS],
])
big = [R.soldier(100 + n, 'SPC', f'Z{n:02d}') for n in range(20)]
res['big'] = R.run([['big', detailed, []]], people=big)['big']
odd = [R.soldier(1, 'SPC', 'Odd', 'quarters')]
res['odd'] = R.run([['odd', detailed, []]], people=odd)['odd']
nf = [R.soldier(1, 'SFC', 'Boone'), R.soldier(2, 'SPC', 'Clerk', no_formation=True),
      R.soldier(3, 'SPC', 'Late', present=False, no_formation=True)]
res['nf'] = R.run([['d', detailed, []], ['s', {**detailed, 'format': 'strength'}, []]], people=nf)
# extra edge cases: null-ish rank, other with notes, excused w/o reason, tdy no ' - ', open-ended
edge = [
  R.soldier(1, '', 'Norank', first=''),
  R.soldier(2, 'XYZ', 'Unknownrank'),
  R.soldier(3, 'SGT', 'Other1', 'other', notes='Quarters', **{'from': '2026-03-16', 'to': ''}),
  R.soldier(4, 'SGT', 'Other2', 'other'),
  R.soldier(5, 'SPC', 'Exc', 'excused', **{'from': '2026-03-17', 'to': '2026-03-17'}),
  R.soldier(6, 'SPC', 'Tdy2', 'tdy', notes='Ranger School', **{'from': '2026-02-30', 'to': '2026-04-01'}),
  R.soldier(7, 'PFC', 'leave1', 'leave', **{'from': '2026-03-01', 'to': ''}),
  R.soldier(8, 'PFC', 'Leave2', 'leave', **{'from': '2026-03-01', 'to': '2026-03-18'}),
  R.soldier(9, 'PFC', 'Pass1', 'pass', **{'from': '', 'to': '2026-03-18'}),
  R.soldier(10, 'SPC', 'Ftr', 'ftr', notes='x'),
  R.soldier(11, 'CPT', 'álvarez'),
  R.soldier(12, 'CPT', 'Alvarez'),
  R.soldier(13, 'SPC', 'Late2', 'late', notes='  ', **{'from': '2026-03-17', 'to': '2026-03-17'}),
]
res['edge'] = R.run([['d', detailed, []], ['s', {**detailed, 'format': 'strength'}, []],
                     ['ds', {**detailed, 'splitLeavePass': True}, [{'name': 'A', 'ids': [2]}]]], people=edge)
res['edgePeople'] = edge
res['roster'] = R.ROSTER

# reportTextKey(): what keeps one report text from being saved twice.
import re, shutil, subprocess
texts = ['', 'HHC', 'Álvarez – 1MAR 😀', res['report']['tree']]
fn = re.search(r'function reportTextKey\(.*?\n}', src, re.S).group(0)
res['textKeys'] = json.loads(subprocess.run(
    [shutil.which('node'), '-e', fn + '\nconsole.log(JSON.stringify(JSON.parse(process.argv[1]).map(t => [t, reportTextKey(7, t)])))',
     json.dumps(texts)], capture_output=True, text=True, check=True).stdout)

js = V.run_js(src)
res['validation'] = [[f, v, e, n] for (f, v), (e, n) in zip(V.CASES, js)]

# The soldier page: groups and labels, phones, addresses, weapons, dates.
def js_fn(name):
    return re.search(r'function ' + name + r'\(.*?\n}', src, re.S).group(0)
def js_const(name):
    return re.search(r'const ' + name + r' = .*?\];', src, re.S).group(0)
phones = ['', '3125550142', '(312) 555-0142', '1-312-555-0142', '+1 312 555 0142', '312-555-014', '31255501425',
          '+44 20 7946 0958', '+49 30 12345678', '+351 912 345 678', '+999 123 4567', '+', 'DSN 312-555-0100',
          '312-555-0142 x204', '555-0142', ' 3125550142 ']
quals = ['', '[]', '[{"weapon":"M4","date":"2026-03-14"},{"weapon":"M9","date":""}]', '[{"weapon":"","date":"2026-03-14"}]',
         'M4 qual 14MAR26', '[{"weapon":"M4"', '{"weapon":"M4"}']
rows = [[{'weapon': 'M4', 'date': '2026-03-14'}, {'weapon': 'M240B', 'date': ''}], [{'weapon': 'A "b" \\ /é', 'date': ''}]]
addresses = [{}, {'address': ' 12 Old Rd '}, {'address': '12 Old Rd', 'address_city': 'Killeen'},
             {'address_street': '100 Demo St', 'address_street2': 'Apt 2', 'address_city': 'Killeen', 'address_state': 'TX', 'address_zip': '76544'},
             {'address_street': '100 Demo St'}, {'address_state': 'TX'}, {'address_zip': '76544', 'address_street2': 'Apt 2'}]
moves = [['2026-03-07', 1], ['2026-12-31', 1], ['2028-02-28', 1], ['2027-02-28', 1], ['2026-03-01', -1], ['2026-01-01', 365]]
probe = '\n'.join(
    [js_const(c) for c in ('PHONE_COUNTRIES', 'MONTHS_UPPER', 'WEAPONS', 'PERSON_DETAIL_GROUPS', 'PROFILE_FIELD_IDS')]
    + [re.search(r'const ' + c + r' = .*?;\n', src, re.S).group(0) for c in ('DIAL_CODES', 'NANP_DIGITS', 'E164_MAX', 'ISO_DATE_RE')]
    + [js_fn(f) for f in ('hasLetters', 'phoneSplit', 'phoneJoin', 'maxNationalDigits', 'nationalDigits', 'formatPhone', 'phoneE164',
                          'isRealDate', 'parseWeapons', 'formatDateWithYear', 'weaponsText', 'addressText', 'addDaysStr')]
    + ['const I = ' + json.dumps({'phones': phones, 'quals': quals, 'rows': rows, 'addresses': addresses, 'moves': moves}) + ';',
       """console.log(JSON.stringify({
         groups: PERSON_DETAIL_GROUPS, ids: PROFILE_FIELD_IDS,
         phones: I.phones.map(p => [p, formatPhone(p), phoneE164(p)]),
         quals: I.quals.map(q => [q, weaponsText(q)]),
         rows: I.rows.map(r => [r, JSON.stringify(r)]),
         addresses: I.addresses.map(a => [a, addressText(a)]),
         moves: I.moves.map(([d, n]) => [d, n, addDaysStr(d, n)]),
         years: ['', '2026-03-14', '2026-12-01'].map(d => [d, formatDateWithYear(d)]) }));"""])
res['soldier'] = json.loads(subprocess.run([shutil.which('node'), '-e', probe], capture_output=True, text=True, check=True).stdout)
res['duty'] = re.findall(r'<option value="([^"]*)"', re.search(r'<select id="dutyType">.*?</select>', src, re.S).group(0))
d = res

def lit(s):
    return '"' + s.replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n') + '"'
def person(p):
    args = [f"id: {p['id']}", f"rank: {lit(p['rank'])}", f"last: {lit(p['last'])}", f"first: {lit(p['first'])}",
            f"unitId: {p['unit_id']}", f"status: {lit(p['status'])}"]
    if p['notes']: args.append(f"notes: {lit(p['notes'])}")
    if p['from']: args.append(f"fromDate: {lit(p['from'])}")
    if p['to']: args.append(f"toDate: {lit(p['to'])}")
    if p['present_date']: args.append(f"presentDate: {lit(p['present_date'])}")
    if p.get('no_formation'): args.append("noFormation: true")
    return 'Person(' + ', '.join(args) + ')'
out = []
out.append('// GENERATED from the JS: expected values below are the output of')
out.append('// buildReport() (tests/test_report_js.py\'s harness) and of validateField() /')
out.append('// normalizeField() (tests/test_validation.py\'s run_js), lifted out of')
out.append('// index.html and run under node 24. Regenerate rather than hand-edit.')
out.append('@testable import PlatoonCore')
out.append('')
out.append('enum JSExpected {')
out.append('    /// tests/test_report_js.py ROSTER (from/to are from_date/to_date here).')
out.append('    static let roster: [Person] = [')
for p in d['roster']: out.append('        ' + person(p) + ',')
out.append('    ]')
out.append('    /// Extra edge cases (blank/unknown rank, Other with notes, open ranges, rollover dates).')
out.append('    static let edgePeople: [Person] = [')
for p in d['edgePeople']: out.append('        ' + person(p) + ',')
out.append('    ]')
out.append('    /// buildReport(ROSTER, ...) keyed by case name.')
out.append('    static let report: [String: String] = [')
for k, v in d['report'].items(): out.append(f'        {lit(k)}: {lit(v)},')
out.append('    ]')
out.append(f'    static let big = {lit(d["big"])}')
out.append(f'    static let odd = {lit(d["odd"])}')
out.append(f'    static let noFormationDetailed = {lit(d["nf"]["d"])}')
out.append(f'    static let noFormationStrength = {lit(d["nf"]["s"])}')
out.append(f'    static let edgeDetailed = {lit(d["edge"]["d"])}')
out.append(f'    static let edgeStrength = {lit(d["edge"]["s"])}')
out.append(f'    static let edgeSplitGrouped = {lit(d["edge"]["ds"])}')
out.append('    /// (text, reportTextKey(7, text)).')
out.append('    static let textKeys: [(String, String)] = [')
for t, k in d['textKeys']: out.append(f'        ({lit(t)}, {lit(k)}),')
out.append('    ]')
out.append('    /// (field, value, validateField (\'\' = ok), normalizeField) for every CASES row.')
out.append('    static let validation: [(String, String, String, String)] = [')
for f, v, e, n in d['validation']:
    out.append(f'        ({lit(f)}, {lit(v)}, {lit(e)}, {lit(n)}),')
out.append('    ]')
g = d['soldier']
def swift_list(name, doc, type_, items):
    out.append('    /// ' + doc)
    out.append(f'    static let {name}: {type_} = [')
    for i in items: out.append('        ' + i + ',')
    out.append('    ]')
def swift_dict(m):
    return '[' + ', '.join(f'{lit(k)}: {lit(v)}' for k, v in m.items()) + ']' if m else '[:]'
swift_list('detailGroups', 'PERSON_DETAIL_GROUPS: "title: field=label, ..."', '[String]',
           [lit(title + ': ' + ', '.join(f'{k}={label}' for k, label in fields)) for title, fields in g['groups']])
swift_list('profileFields', 'PROFILE_FIELD_IDS', '[String]', [lit(i) for i in g['ids']])
swift_list('dutyTypes', "#dutyType's options", '[String]', [lit(i) for i in d['duty']])
swift_list('phones', '(value, formatPhone, phoneE164)', '[(String, String, String)]', [f'({lit(a)}, {lit(b)}, {lit(c)})' for a, b, c in g['phones']])
swift_list('weaponTexts', '(weapons_qual, weaponsText)', '[(String, String)]', [f'({lit(a)}, {lit(b)})' for a, b in g['quals']])
swift_list('weaponRows', '(weapon and date pairs, JSON.stringify)', '[([(String, String)], String)]',
           ['([' + ', '.join(f"({lit(r['weapon'])}, {lit(r['date'])})" for r in a) + f'], {lit(b)})' for a, b in g['rows']])
swift_list('addresses', '(profile, addressText)', '[([String: String], String)]', [f'({swift_dict(a)}, {lit(b)})' for a, b in g['addresses']])
swift_list('moves', '(day, n, addDaysStr)', '[(String, Int, String)]', [f'({lit(a)}, {n}, {lit(b)})' for a, n, b in g['moves']])
swift_list('years', '(day, formatDateWithYear)', '[(String, String)]', [f'({lit(a)}, {lit(b)})' for a, b in g['years']])
out.append('}')
text = '\n'.join(out) + '\n'
for n in (300, 201):
    text = text.replace('"' + 'x' * n + '"', f'String(repeating: "x", count: {n})')
dest = os.path.join(ROOT, 'mobile', 'native', 'PlatoonCore', 'Tests', 'PlatoonCoreTests', 'JSExpected.swift')
open(dest, 'w', encoding='utf-8').write(text)
print('wrote', dest)
