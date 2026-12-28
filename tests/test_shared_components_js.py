"""Modals, toasts, api() failures and the date picker, driven in a real browser.

Every page is built on these, and each check here is a way a leader lost work
or was told the wrong thing: "could not load" replacing "may not be saved", a
stray tap throwing away a half-filled form, a held Enter answering the confirm
it had just opened. No server, no DB.

Run with: python tests/test_shared_components_js.py
"""
import pathlib
import sys

SKIP_PREFIX = 'SKIPPED (not ok): '
SKIP_SUFFIX = ' — shared-component checks did NOT run'

try:
    from playwright.sync_api import sync_playwright
except ImportError:
    print(SKIP_PREFIX + 'playwright not installed' + SKIP_SUFFIX)
    sys.exit(0)

URL = (pathlib.Path(__file__).resolve().parent.parent / 'index.html').as_uri()
OPEN = "[...document.querySelectorAll('.modal-overlay.active')].map(m => m.id)"


def check_api_failures(page):
    # A failed write reloads the roster; with the connection gone that fails
    # too, and its message must not replace the one about the lost change.
    text, region = page.evaluate("""async () => {
      const real = window.fetch;
      window.fetch = async () => { throw new TypeError('offline'); };
      currentUnit = { id: 1, slug: 'x', name: 'X' };
      await api('POST', '/personnel', {});
      await new Promise(r => setTimeout(r, 150));
      window.fetch = real; currentUnit = null;
      const t = document.getElementById('apiToast');
      return [t.textContent, t.parentElement.id];
    }""")
    assert 'may not be saved' in text, f'the write failure was replaced on screen: {text!r}'
    assert region == 'toastUrgent', region
    # A request that never answers gives up rather than holding its button.
    out = page.evaluate("""async () => {
      const real = window.fetch, st = window.setTimeout;
      window.setTimeout = (f, t) => st(f, t === API_TIMEOUT_MS ? 50 : t);
      window.fetch = (u, q) => new Promise((_, no) => q.signal.addEventListener('abort', () => no(new Error('aborted'))));
      const r = await api('GET', '/x', null, { quiet: true });
      window.fetch = real; window.setTimeout = st;
      return r;
    }""")
    assert out is None


def check_toast_action(page):
    page.evaluate("window.__ran = 0; showToast('Saved.', 'success', { label: 'Undo', run: () => { window.__ran++; } })")
    assert page.evaluate("document.getElementById('apiToast').parentElement.id") == 'toastPolite'
    page.click('.app-toast-action')
    assert page.evaluate('window.__ran') == 1
    assert not page.locator('#apiToast').is_visible(), 'the toast stays after its action'
    page.evaluate("showToast('plain', 'info')")
    assert page.locator('.app-toast-action').count() == 0, 'the next toast kept the old Undo'


def check_modals(page):
    # Untouched: a tap outside closes it. Typed in: it asks, and keeps the text.
    page.evaluate("document.getElementById('addModal').classList.add('active')")
    page.mouse.click(4, 4)
    page.wait_for_timeout(60)
    assert page.evaluate(OPEN) == []
    page.evaluate("document.getElementById('addModal').classList.add('active')")
    page.fill('#addLast', 'Smithers')
    # Selecting the text and letting go outside the box is not a tap outside.
    box = page.locator('#addLast').bounding_box()
    page.mouse.move(box['x'] + 40, box['y'] + 8)
    page.mouse.down()
    page.mouse.move(4, box['y'] + 8)
    page.mouse.up()
    page.wait_for_timeout(60)
    assert page.evaluate(OPEN) == ['addModal'], 'a drag out of a field dismissed the modal'
    for leave in (lambda: page.mouse.click(4, 4), lambda: page.keyboard.press('Escape')):
        leave()
        page.wait_for_timeout(60)
        assert 'confirmModal' in page.evaluate(OPEN), 'typed input was thrown away without asking'
        page.click('#confirmCancelBtn')
        page.wait_for_timeout(60)
        assert page.evaluate(OPEN) == ['addModal']
        assert page.input_value('#addLast') == 'Smithers'
    page.keyboard.press('Escape')
    page.click('#confirmOkBtn')
    page.wait_for_timeout(60)
    assert page.evaluate(OPEN) == [], 'Discard did not close it'
    # The confirm is announced as what it is, with its question and reason.
    box = page.locator('#confirmModal [role="alertdialog"]')
    assert box.get_attribute('aria-labelledby') == 'confirmTitle'
    assert box.get_attribute('aria-describedby') == 'confirmBody'


def check_held_enter(page):
    page.evaluate("""() => {
      window.__answer = null;
      const b = document.createElement('button');
      b.id = 'askBtn'; b.textContent = 'ask';
      b.onclick = () => confirmDialog('Sure?', '', 'Yes').then(v => { window.__answer = v; });
      document.body.appendChild(b); b.focus();
    }""")
    for _ in range(4):
        page.keyboard.down('Enter')   # the 2nd on are repeats
    page.wait_for_timeout(60)
    assert page.evaluate(OPEN) == ['confirmModal'], 'a held Enter answered the confirm it opened'
    page.keyboard.up('Enter')
    page.keyboard.press('Enter')
    page.wait_for_timeout(60)
    assert page.evaluate('window.__answer') is True, 'a fresh Enter must still confirm'
    page.evaluate("document.getElementById('askBtn').remove()")


def check_date_picker(page):
    page.evaluate("""() => {
      document.getElementById('dutyDate').value = '2027-01-31';
      document.getElementById('dutyModal').classList.add('active');
    }""")
    page.focus('#dutyDate')
    page.keyboard.press('Alt+ArrowDown')
    focused = "document.activeElement.getAttribute('aria-label')"
    assert page.evaluate(focused) == 'Sun 31 Jan 2027', page.evaluate(focused)
    # The modal's full-width field rule must not stretch these under the arrows.
    sel, nav = page.locator('.rp-sel').first.bounding_box(), page.locator('.rp-nav.prev').bounding_box()
    assert sel['x'] >= nav['x'] + nav['width'], (sel, nav)
    page.keyboard.press('PageDown')                       # a short month: its last day
    assert page.evaluate(focused) == 'Sun 28 Feb 2027', page.evaluate(focused)
    page.keyboard.press('ArrowRight')                     # over the month's edge
    assert page.evaluate(focused) == 'Mon 1 Mar 2027', page.evaluate(focused)
    page.keyboard.press('Enter')
    assert page.input_value('#dutyDate') == '2027-03-01'
    assert page.evaluate('document.activeElement.id') == 'dutyDate', 'focus was not handed back to the field'
    page.keyboard.press('Alt+ArrowDown')
    page.keyboard.press('Escape')
    assert page.locator('.rp-pop').count() == 0 and page.evaluate(OPEN) == ['dutyModal'], \
        'Escape must close the calendar, not the modal under it'
    # Focusing a field can scroll it into view, and that scroll event lands a
    # frame after the calendar opened: only the field really moving closes it.
    page.evaluate("""() => {
      document.body.style.minHeight = '3000px';
      window.scrollTo(0, 40);
      document.getElementById('dutyDate').dispatchEvent(new MouseEvent('mousedown', { bubbles: true, cancelable: true }));
    }""")
    page.wait_for_timeout(100)
    assert page.locator('.rp-pop').count() == 1, 'a late scroll event closed the calendar that had just opened'
    page.evaluate("""() => {
      document.getElementById('dutyDate').style.marginTop = '60px';
      document.dispatchEvent(new Event('scroll'));
    }""")
    assert page.locator('.rp-pop').count() == 0, 'the calendar stayed behind when its field moved'
    page.evaluate("""() => {
      document.getElementById('dutyDate').style.marginTop = document.body.style.minHeight = '';
      document.getElementById('dutyModal').classList.remove('active');
    }""")


def main():
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page(viewport={'width': 1200, 'height': 900})
        page.set_default_timeout(4000)
        page.goto(URL, wait_until='domcontentloaded')
        page.wait_for_timeout(300)
        page.evaluate("showAppScreen('platoon')")   # the modals live inside it
        for check in (check_api_failures, check_toast_action, check_modals, check_held_enter, check_date_picker):
            check(page)
        browser.close()
    print('ok')


if __name__ == '__main__':
    main()
