"""Browser regressions for settings, sub-units, the TDY lists and navigation.

Runs the real SPA with local synthetic fixtures; needs no database or Clerk.
Run with python3 tests/test_settings_usability.py (Playwright + Chromium).
"""
import functools
import json
from http.server import ThreadingHTTPServer
import threading

from test_mobile_usability import ROOT, Handler, fixtures


def refuse_puts(page):
    """Every write fails, as it does with no signal; the calls are recorded."""
    page.evaluate("""() => {
      window.__puts = [];
      window.api = (method, path, body) => {
        if (method === 'GET') return window.__fixtureApi(method, path, body);
        window.__puts.push([method, path, body]);
        return Promise.resolve(null);
      };
    }""")


def test_a_list_entry_that_did_not_save_is_not_shown(page):
    page.evaluate("openTdyLists('schools')")
    before = page.evaluate('tdyLists.schools.slice()')
    refuse_puts(page)
    page.fill('#tdyListAdd', 'Pathfinder')
    page.keyboard.press('Enter')
    page.wait_for_function('window.__puts.length === 1')
    page.wait_for_function("document.activeElement.id === 'tdyListAdd'")
    assert page.evaluate('tdyLists.schools') == before, 'an unsaved school is listed as if it had saved'
    assert 'Pathfinder' not in page.inner_text('#tdyListsView table')
    assert page.input_value('#tdyListAdd') == 'Pathfinder', 'the typed entry was lost with the failed save'


def test_time_zone_asks_before_moving_the_organization(page):
    page.evaluate("currentUser.role = 'owner'; openSettings(true, 'timezone')")
    refuse_puts(page)
    zone = page.evaluate('APP_TZ')
    page.select_option('#orgTimezone', 'Asia/Seoul')
    page.wait_for_selector('#confirmModal.active')
    page.click('#confirmCancelBtn')
    page.wait_for_function(f"document.getElementById('orgTimezone').value === {json.dumps(zone)}")
    assert page.evaluate('window.__puts') == [], 'declining still changed the time zone'


def test_units_page_offers_only_what_works(page):
    page.evaluate('(async () => { openUnits(); await refreshUnitsPage(); })()')
    page.wait_for_selector('.unit-row')
    offered = page.evaluate("""() => [...document.querySelectorAll('.unit-row .btn-danger')]
      .map(b => Number(b.getAttribute('onclick').match(/\\d+/)[0]))
      .filter(id => unitHeadcount(id) || unitChildren(id).length)""")
    assert offered == [], f'Delete is offered on units the server will refuse to delete: {offered}'
    left = page.locator('.unit-row').first.bounding_box()['x']
    assert left >= 12, f'the Sub-units page has no gutter on a phone (starts at {left}px)'
    page.locator('.unit-row button', has_text='Add sub-unit').first.click()
    refuse_puts(page)
    page.keyboard.type('Weapons Platoon')
    page.evaluate('renderUnits()')
    assert page.input_value('#newChildName') == 'Weapons Platoon', 'a redraw threw away the typed name'
    page.keyboard.press('Enter')
    page.wait_for_function('window.__puts.length === 1')
    assert page.evaluate('window.__puts[0][2].name') == 'Weapons Platoon', 'Enter does not add the sub-unit'


def test_bottom_nav_shows_where_you_are(page):
    lit = "[...document.querySelectorAll('.dash-bottomnav [aria-current]')].map(b => b.textContent.trim())"
    assert page.evaluate(lit) == ['Accountability']
    for opener in ('openSettings()', 'openUnits()', 'openAvailability()'):
        page.evaluate(opener)
        assert page.evaluate(lit) == ['More'], f'{opener}: no tab says where this page lives'
    page.evaluate('openDirectory()')
    assert page.evaluate(lit) == ['Directory']


def test_the_open_settings_page_is_visible_in_the_sidebar(page):
    page.set_viewport_size({'width': 1280, 'height': 800})
    page.evaluate("openSettings(true, 'data')")
    assert page.evaluate("""() => {
      const nav = document.getElementById('settingsNav').getBoundingClientRect();
      const on = document.querySelector('#settingsNav .active').getBoundingClientRect();
      return on.top >= nav.top - 1 && on.bottom <= nav.bottom + 1;
    }"""), 'the current page is scrolled out of the settings nav'


def test_search_says_where_it_looked_for_people(page):
    page.fill('#globalSearch', 'zzzz')
    assert 'only' in page.inner_text('#globalSearchResults'), 'a unit search does not say it covers one unit'
    page.evaluate('goHome()')
    page.fill('#globalSearch', 'zzzz')
    assert 'open their unit' in page.inner_text('#globalSearchResults')
    assert 'people' not in page.get_attribute('#globalSearch', 'placeholder'), 'home offers a people search it does not do'


def main():
    try:
        from playwright.sync_api import sync_playwright, Error
    except ImportError:
        print('SKIPPED (not ok): Playwright is required for settings usability checks')
        return
    env, data = fixtures()
    httpd = ThreadingHTTPServer(('127.0.0.1', 0), functools.partial(Handler, directory=str(ROOT)))
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    base = f'http://127.0.0.1:{httpd.server_port}'
    failures = []
    cases = [value for name, value in globals().items() if name.startswith('test_') and callable(value)]
    try:
        with sync_playwright() as pw:
            try:
                browser = pw.chromium.launch()
            except Error:
                print('SKIPPED (not ok): Chromium is required for settings usability checks')
                return
            try:
                for test in cases:
                    page = browser.new_page(viewport={'width': 390, 'height': 844})
                    page.set_default_timeout(5000)
                    page.route('**/*', lambda route: route.continue_()
                               if route.request.url.startswith(base + '/') else route.abort())
                    page.route('**/api/auth/config', lambda route: route.fulfill(
                        content_type='application/json', body=json.dumps({'enabled': False})))
                    try:
                        page.goto(base)
                        page.evaluate(env['INIT_JS'], data)
                        page.evaluate(env['ENTER_UNIT_JS'], 1)
                        page.evaluate('window.__fixtureApi = window.api')
                        test(page)
                        print('PASS', test.__name__)
                    except Exception as exc:
                        failures.append((test.__name__, str(exc)))
                        print('FAIL', test.__name__, str(exc))
                    finally:
                        page.close()
            finally:
                browser.close()
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)
    assert not failures, f'{len(failures)} settings usability checks failed: {failures}'
    print(f'ok: {len(cases)} settings and navigation checks')


if __name__ == '__main__':
    main()
