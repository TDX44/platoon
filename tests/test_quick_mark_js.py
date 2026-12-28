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
