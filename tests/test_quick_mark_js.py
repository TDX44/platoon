"""Quick mark's order of events, lifted out of index.html and run under node.

What it marks is whatever list was sent, so the photo sent must be the one on
screen, one tap must be one save, and an answer that comes back after the sheet
was closed must mark nobody.

Run with: python tests/test_quick_mark_js.py
"""
import json
import os
import re
import shutil
import subprocess
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INDEX = os.path.join(ROOT, 'index.html')

STUBS = r'''
const els = {};
const el = id => els[id] = els[id] || { id, value: '', textContent: '', innerHTML: '', hidden: false, disabled: false,
  removeAttribute() {}, focus() {}, contains: () => false, querySelector: () => null, classList: { add() {}, remove() {} } };
const document = { getElementById: el, querySelectorAll: () => [], querySelector: () => null, activeElement: null, body: {} };
const toasts = [], showToast = (msg, type, action) => toasts.push([msg, !!action]);
const topModal = () => null;
const entries = [{ person_id: 1, result: 'pending', note: '' }, { person_id: 2, result: 'pending', note: '' }];
const fullAcc = { check: { check: { id: 7, open: true }, entries }, sending: new Set(), undo: null };
const fullAccEntry = pid => entries.find(e => e.person_id === Number(pid)) || null;
const quickMarkResultHtml = r => JSON.stringify(r);
const defer = () => { const d = {}; d.promise = new Promise((ok, no) => { d.ok = ok; d.no = no; }); return d; };
const tick = () => new Promise(r => setTimeout(r, 0));
const sent = [], replies = [], photos = {};
const api = (m, path, body) => { sent.push(body); const d = defer(); replies.push(d); return d.promise; };
const quickMarkJpeg = file => (photos[file] = defer()).promise;
const saves = [];
const fullAccSendMarks = marks => { const d = defer(); saves.push({ marks, d }); return d.promise.then(ok => { fullAcc.undo = ok ? () => true : null; return ok; }); };
'''

DRIVER = r'''
(async () => {
  const out = {}, btn = el('quickMarkBtn');
  // Swapping the photo: the first one is never sent in the second one's place.
  openQuickMark();
  quickMarkLoad('one'); photos.one.ok('ONE'); await tick();
  out.one = [quickMark.photo, btn.disabled];
  quickMarkLoad('two'); runQuickMark();
  out.swapping = [quickMark.photo, btn.disabled, btn.textContent, sent.length];
  quickMarkLoad('three'); photos.three.ok('THREE'); await tick(); photos.two.ok('TWO'); await tick();
  out.last = [quickMark.photo, btn.disabled];
  // Removed while it was being prepared: it stays gone.
  quickMarkLoad('four'); quickMarkDropPhoto(); photos.four.ok('FOUR'); await tick();
  out.removed = [quickMark.photo, btn.disabled];
  quickMarkLoad('bad'); photos.bad.no(new Error('no image')); await tick();
  out.bad = [quickMark.photo, btn.disabled, toasts.length];

  // Closed while it was being read: the answer marks nobody, and leaves alone
  // the sheet that was opened since.
  el('quickMarkText').value = 'old'; runQuickMark(); runQuickMark();
  out.oneRead = sent.length;
  closeQuickMark(); openQuickMark();
  el('quickMarkText').value = 'new'; runQuickMark();
  out.second = [sent.length, btn.disabled];
  replies[0].ok({ matched: [{ person_id: 1 }], check: [] }); await tick();
  out.stale = [saves.length, quickMark.result, btn.disabled];
  replies[1].ok({ matched: [{ person_id: 1 }, { person_id: 2 }], check: [] }); await tick();
  out.saving = [saves.length, saves[0].marks.map(m => [m.person_id, m.seen_result]), btn.disabled];
  // It fails; a double tap on the retry is one save, and ends as saved.
  saves[0].d.ok(false); await tick();
  out.failed = quickMark.result.failed;
  quickMarkSave(); quickMarkSave();
  out.retry = saves.length;
  saves[1].d.ok(true); await tick();
  out.done = [quickMark.result.failed, quickMark.result.saved, !!quickMark.undo, btn.disabled];

  // Closed while it was saving: said in a toast with Undo, not in the next sheet.
  openQuickMark(); el('quickMarkText').value = 'x'; runQuickMark();
  replies[2].ok({ matched: [{ person_id: 1 }], check: [] }); await tick();
  closeQuickMark(); openQuickMark(); toasts.length = 0;
  saves[2].d.ok(true); await tick();
  out.closedSaving = [toasts, quickMark.result, quickMark.undo];
  console.log(JSON.stringify(out));
})();
'''


# Undo against a server that has moved on: `server` is what is stored, and the
# page's own list is only as fresh as its last answer.
UNDO = r'''
const toasts = [], showToast = msg => toasts.push(msg);
const FULLACC_RESULTS = { accounted: 'Accounted' }, FULLACC_MARK_BATCH = 2;
const fullAccWho = e => 'P' + e.person_id, fullAccActive = () => false, renderFullAccRows = () => {};
const mark = (person_id, result, note, marked_by, marked_at) => ({ person_id, result, method: '', note, marked_by, marked_at });
let server, clock = 0, posts = 0;
const fullAcc = { sending: new Set(), req: 0 };
const api = async (m, path, body) => {
  posts++;
  const at = x => server.find(e => e.person_id === x.person_id);
  const off = body.marks.filter(x => ['result', 'marked_by', 'marked_at'].some(k => x['seen_' + k] !== undefined && x['seen_' + k] !== at(x)[k]));
  if (off.length) return { status: 409, error: 'mark_changed', report: '', entries: off.map(x => ({ ...at(x) })) };
  clock++;
  body.marks.forEach(x => Object.assign(at(x), { result: x.result, note: x.note, marked_by: x.result === 'pending' ? '' : 'me', marked_at: x.result === 'pending' ? '' : 't' + clock }));
  return { check: { id: 7 }, report: '', entries: body.marks.map(x => ({ ...at(x) })) };
};
const scene = async (changed, people = [1, 2, 3]) => {
  server = people.map(i => mark(i, 'pending', '', '', ''));
  fullAcc.check = { check: { id: 7 }, entries: server.map(e => ({ ...e })) };
  await fullAccSendMarks(people.map(person_id => ({ person_id, result: 'accounted', method: '', note: '' })));
  const undo = fullAcc.undo;
  // Another leader adds a note; this page has not refreshed.
  changed.forEach(i => Object.assign(server[i - 1], { note: 'at the ER', marked_by: 'other', marked_at: 't9' }));
  toasts.length = 0; posts = 0;
  const ok = await undo();
  return [ok, server.map(e => e.result + e.note), toasts, posts].map(x => JSON.parse(JSON.stringify(x)));
};
(async () => console.log(JSON.stringify({ none: await scene([]), one: await scene([3]), first: await scene([1]), all: await scene([1, 2, 3]),
  many: await scene([1, 3, 5, 7], [1, 2, 3, 4, 5, 6, 7, 8]) })))();
'''


def check_undo(src, node):
    parts = [UNDO.split('(async () => console')[0], fn(src, 'fullAccEntry'), fn(src, 'fullAccSendMarks'),
             fn(src, 'fullAccUndo'), '(async () => console' + UNDO.split('(async () => console')[1]]
    proc = subprocess.run([node, '-e', '\n'.join(parts)], capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, proc.stderr
    out = json.loads(proc.stdout)
    left = 'Undone. 1 changed since by another leader was left alone.'
    want = {
        'none': [True, ['pending'] * 3, ['Undone.'], 2],
        # The first batch went back before the second was refused.
        'one': [True, ['pending', 'pending', 'accountedat the ER'], [left], 2],
        'first': [True, ['accountedat the ER', 'pending', 'pending'], [left], 2],
        'all': [False, ['accountedat the ER'] * 3, ['Not undone: another leader has changed it since.'], 2],
        # A refusal in every batch still ends with everyone else put back.
        'many': [True, ['accountedat the ER', 'pending'] * 4,
                 ['Undone. 4 changed since by another leader were left alone.'], 6],
    }
    for k, v in want.items():
        assert out[k] == v, (k, out[k], v)


def fn(src, name):
    m = re.search(r'(async )?function ' + name + r'\(.*?\n\}', src, re.S)
    assert m, f'could not find {name}() in index.html — was it renamed or removed?'
    return m.group(0)


def main():
    src = open(INDEX, encoding='utf-8').read()
    node = shutil.which('node')
    assert node, 'node is required to run the frontend rules (it ships with the CI image)'
    state = re.search(r'let quickMark = \{.*?\};', src)
    assert state, 'could not find quickMark in index.html'
    parts = [STUBS, state.group(0)] + [fn(src, n) for n in (
        'openQuickMark', 'closeQuickMark', 'quickMarkDropPhoto', 'quickMarkLoad', 'quickMarkBusy', 'runQuickMark',
        'quickMarkSort', 'quickMarkSave', 'drawQuickMark')] + [DRIVER]
    path = os.path.join(tempfile.mkdtemp(), 'quickmark.js')
    with open(path, 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(parts))
    check_undo(src, node)
    proc = subprocess.run([node, path], capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, proc.stderr
    out = json.loads(proc.stdout)
    want = {
        'one': ['ONE', False], 'swapping': ['', True, 'Preparing the photo\u2026', 0], 'last': ['THREE', False],
        'removed': ['', False], 'bad': ['', False, 1],
        'oneRead': 1, 'second': [2, True], 'stale': [0, None, True],
        'saving': [1, [[1, 'pending'], [2, 'pending']], True], 'failed': True, 'retry': 2,
        'done': [False, [1, 2], True, False],
        'closedSaving': [[['1 marked accounted for.', True]], None, None],
    }
    for key, value in want.items():
        assert out[key] == value, f'{key}: expected {value}, got {out[key]}'
    print('ok')


if __name__ == '__main__':
    main()
