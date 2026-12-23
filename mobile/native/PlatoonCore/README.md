# PlatoonCore

The shared logic of the native iOS app (`mobile/native/`): the API models
(`Me`, `OrgUnit`, `Person`, `Absence`, `APIErrorBody`, ...) and the pure rules
that live in the web client's `index.html`, ported to Swift:

- rank order, who is unaccounted, same-day late/excused, `REASON_FIELDS`
- the formation queue (`formationQueue`, `formationRemaining`, `formationToDate`)
- one formation (`FormationRun`: whose card is up, who comes back; the finish
  screen's `FormationTally`; `formationNow`; `formationDraft`)
- the unit tree (`UnitTree`: children, subtree, tree order, rolled-up counts)
  and the home screen's card/status numbers
- the report text (`buildReport`, Detailed and Strength, BY UNIT)
- the report history: which texts are saved already (`ReportSavedLog`,
  `reportTextKey`) and its models
- profile field validation (`validateField`, `normalizeField`, phone helpers)
- the roster's sections, search and away rows, and what marking a soldier present
  would do (`rosterSections`, `awayDetail`, `markPresentPlan`)
- the status form: what is missing, the dates and the request (`AbsenceDraft`)
- the directory: order, search, what a row says, and when a phone may be dialled
  (`directorySort`, `matchesDirectorySearch`, `phoneUse`)
- availability: the question (`AvailabilityQuestion`, at most 366 days) and the answer
- the duty roster's types, notes limit, entries and conflicts
- the profile: its groups and fields, and an edit of it that knows what changed
  (`SoldierProfile`, `ProfileDraft`, `IdentityDraft`)
- email notifications: the settings, a change to them, `HH:MM` (`NotificationPrefs`,
  `ClockTime`)
- quick add: the request, the proposals, and a status form filled from one
- `DutyDay`: today's date on the organization's clock (`Me.timezone`)

Foundation only, no UIKit or SwiftUI, so it builds and tests on Linux.
Background for every rule is in `CLAUDE.md` and `mobile/NATIVE_PLAN.md`.

## The rule

**The JS tests are the spec; change both.** Each rule here is a copy of a
function in `index.html` that a test under `tests/` runs with node
(`test_formation_order.py`, `test_report_js.py`, `test_unit_tree_js.py`,
`test_org_chart_js.py`, `test_validation.py`). The XCTests port those cases
one for one. (The roster sections and the status form have no JS test; their
XCTests were written from `render()`, `dashAwayRow()` and the absence modal; the
Phase 3 rules, in `DailyTests` and `ProfileTests`, from their own pages, with values
from the JS where it has a function.) `Tests/PlatoonCoreTests/JSExpected.swift` holds output printed by
the JS itself (whole report texts, the validation table): if you change a rule
in `index.html`, change it here too and regenerate those values from the JS
with `python3 mobile/native/PlatoonCore/scripts/gen_js_expected.py`,
never by hand from the Swift.

## Running the tests

On Linux (no Swift install needed):

```bash
docker run --rm -v "$PWD/mobile/native/PlatoonCore:/pkg" -w /pkg swift:6.0-jammy swift test
```

On the Mac: `swift test` in this directory, or open `Package.swift` in Xcode
and press Cmd-U.
