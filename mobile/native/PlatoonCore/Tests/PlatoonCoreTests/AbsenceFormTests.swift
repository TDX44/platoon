import XCTest
@testable import PlatoonCore

/// The status form: absenceFormProblem()'s cases from
/// tests/test_frontend_guards_js.py, the server's _absence_window(), and what
/// an edit must keep.
final class AbsenceFormTests: XCTestCase {
    let today = "2026-03-17"

    private func row(_ status: String, _ from: String, _ to: String, notes: String = "", location: String = "",
                     series: String? = nil) -> Absence {
        Absence(id: 5, personId: 1, status: status, fromDate: from, toDate: to, notes: notes, state: "active",
                seriesId: series, location: location)
    }

    func testAbsenceFormProblem() {
        XCTAssertEqual(absenceFormProblem("", "2026-03-01", ""), "Pick a status first.")
        XCTAssertEqual(absenceFormProblem("leave", "2026-03-01", ""), "Leave needs an end date.")
        XCTAssertEqual(absenceFormProblem("pass", "2026-03-01", ""), "A pass needs an end date.")
        XCTAssertEqual(absenceFormProblem("leave", "2026-03-01", "2026-03-04"), "")
        XCTAssertEqual(absenceFormProblem("tdy", "2026-03-01", ""), "")
        XCTAssertEqual(absenceFormProblem("late", "2026-03-01", "2026-03-01"), "")
    }

    func testANewBookingPreselectsNothing() {
        var d = AbsenceDraft(today: today)
        XCTAssertEqual(d.problem(today: today), "Pick a status first.")
        d.status = "leave"
        XCTAssertEqual(d.problem(today: today), "Leave needs an end date.")
        d.setTo("2026-03-20")
        XCTAssertNil(d.problem(today: today))
        XCTAssertEqual(d.payload(today: today),
                       AbsencePayload(status: "leave", fromDate: today, toDate: "2026-03-20", notes: "", location: ""))
    }

    func testMovingTheStartPastTheEndClearsTheEnd() {
        var d = AbsenceDraft(today: today)
        d.status = "leave"; d.setTo("2026-03-20"); d.setFrom("2026-03-19")
        XCTAssertEqual(d.to, "2026-03-20")
        d.setFrom("2026-03-25")
        XCTAssertEqual(d.to, "")
        d.setTo("2026-03-01")
        XCTAssertEqual(d.problem(today: today), "The absence ends before it starts.")
    }

    func testLateAndExcusedAreTodayWhateverDatesWereLeftBehind() {
        var d = AbsenceDraft(today: today)
        d.status = "leave"; d.setFrom("2026-03-19"); d.setTo("2026-03-25")
        for status in SAME_DAY_STATUSES {
            d.status = status
            XCTAssertTrue(d.datesFixedToToday(today))
            XCTAssertEqual(d.payload(today: today).fromDate, today)
            XCTAssertEqual(d.payload(today: today).toDate, today)
        }
        // Midnight passes with the form open: it is the new day that is booked.
        XCTAssertEqual(d.payload(today: "2026-03-18").fromDate, "2026-03-18")
        d.status = "leave"
        XCTAssertEqual(d.payload(today: today).toDate, "2026-03-25", "the typed dates come back")
    }

    func testEditingAnExcusedRowOnAnotherDayKeepsItsDate() {
        var d = AbsenceDraft(editing: row("excused", "2026-03-20", "2026-03-20", notes: "Dental appointment"), today: today)
        XCTAssertFalse(d.datesFixedToToday(today))
        d.reason = "Medical appointment"
        XCTAssertEqual(d.payload(today: today),
                       AbsencePayload(status: "excused", fromDate: "2026-03-20", toDate: "2026-03-20",
                                      notes: "Medical appointment", location: ""))
        d.status = "late"
        XCTAssertTrue(d.datesFixedToToday(today))
    }

    func testReasonAndTDYNotes() {
        var d = AbsenceDraft(today: today)
        d.status = "excused"; d.reason = "  Sick call "
        XCTAssertEqual(d.payload(today: today).notes, "Sick call")
        d.status = "tdy"; d.school = "Ranger School"
        XCTAssertEqual(d.payload(today: today).notes, "Ranger School")
        d.location = " Fort Moore"
        XCTAssertEqual(d.payload(today: today).notes, "Ranger School - Fort Moore")
        d.school = ""
        XCTAssertEqual(d.payload(today: today).notes, "Fort Moore")
        d.status = "ftr"
        XCTAssertEqual(d.payload(today: today).notes, "", "FTR has no field, so nothing typed elsewhere leaks into it")
    }

    func testAnUntouchedEditSendsTheRowBack() {
        for r in [row("tdy", "2026-03-10", "2026-03-24", notes: "Ranger School - Fort Moore - Bldg 4"),
                  row("tdy", "2026-03-10", "", notes: "Ranger School"),
                  row("tdy", "2026-03-10", "2026-03-24", notes: "Ranger School", location: "Fort Moore"),
                  row("leave", "2026-03-10", "2026-03-24", notes: "Paternity", location: "Home"),
                  row("ftr", "2026-03-16", "", notes: "No answer"),
                  row("other", "2026-03-16", "2026-03-18", notes: "Quarters")] {
            let out = AbsenceDraft(editing: r, today: today).payload(today: today)
            XCTAssertEqual(out, AbsencePayload(status: r.status, fromDate: r.fromDate, toDate: r.toDate,
                                               notes: r.notes, location: r.location))
        }
    }

    func testNotesTheFormCannotShowAreKeptAndSaidSo() {
        var d = AbsenceDraft(editing: row("leave", "2026-03-10", "2026-03-24", notes: "Paternity"), today: today)
        XCTAssertEqual(d.keptNotes, "Paternity")
        d.setTo("2026-03-28")
        XCTAssertEqual(d.payload(today: today).notes, "Paternity")
        d.status = "excused"
        XCTAssertEqual(d.payload(today: today).notes, "Paternity", "nothing typed in the new field")
        d.reason = "Sick call"
        XCTAssertEqual(d.keptNotes, "")
        XCTAssertEqual(d.payload(today: today).notes, "Sick call")
        // The field was shown filled and the leader emptied it: that is a choice.
        var quarters = AbsenceDraft(editing: row("other", "2026-03-16", "2026-03-18", notes: "Quarters"), today: today)
        quarters.reason = ""
        XCTAssertEqual(quarters.payload(today: today).notes, "")
    }

    func testWhatABookingWouldEnd() {
        let running = Absence(id: 9, personId: 1, status: "leave", fromDate: "2026-03-10", toDate: "2026-03-24", state: "active")
        var d = AbsenceDraft(today: today)
        d.status = "excused"
        XCTAssertEqual(d.wouldEnd(running, today: today)?.id, 9)
        XCTAssertNil(d.wouldEnd(nil, today: today))
        d.status = "tdy"; d.setFrom("2026-04-01")
        XCTAssertNil(d.wouldEnd(running, today: today), "it starts later: nothing ends today")
        d.status = "leave"; d.setFrom("2026-03-10"); d.setTo("2026-03-24")
        XCTAssertNil(d.wouldEnd(running, today: today), "the same booking twice is not a second one")
        XCTAssertNil(AbsenceDraft(editing: running, today: today).wouldEnd(running, today: today))
    }

    func testAnAbsenceThatStartsBeforeTheRunningOneIsBlocked() {
        // server.py's _sync_person_status(): the latest start wins, then the highest id.
        let running = Absence(id: 9, personId: 1, status: "tdy", fromDate: "2026-03-10", toDate: "2026-03-24", state: "active")
        var d = AbsenceDraft(today: today)
        d.status = "leave"; d.setFrom("2026-03-05"); d.setTo("2026-03-30")
        XCTAssertNil(d.wouldEnd(running, today: today), "it is the new one that would end")
        XCTAssertEqual(d.blocked(by: running, today: today)?.contains("TDY, 10MAR – 24MAR"), true)
        d.setFrom("2026-03-10")
        XCTAssertEqual(d.wouldEnd(running, today: today)?.id, 9, "same start: the newer row wins")
        XCTAssertNil(d.blocked(by: running, today: today))
        d.setFrom("2026-03-05"); d.setTo("2026-03-08")
        XCTAssertNil(d.blocked(by: running, today: today), "over already: it belongs in the history")
        XCTAssertNil(d.blocked(by: nil, today: today))

        // An edited row keeps its id.
        let scheduled = Absence(id: 4, personId: 1, status: "leave", fromDate: "2026-04-01", toDate: "2026-04-05", state: "scheduled")
        var e = AbsenceDraft(editing: scheduled, today: today)
        XCTAssertNil(e.blocked(by: running, today: today))
        e.setFrom("2026-03-10")
        XCTAssertNotNil(e.blocked(by: running, today: today))
        e.setFrom("2026-03-11")
        XCTAssertEqual(e.wouldEnd(running, today: today)?.id, 9)
        XCTAssertNil(AbsenceDraft(editing: running, today: today).blocked(by: running, today: today))
    }

    func testAbsenceTitle() {
        XCTAssertEqual(absenceTitle(row("leave", "2026-03-10", "2026-03-24")), "Leave, 10MAR – 24MAR")
        XCTAssertEqual(absenceTitle(row("excused", today, today)), "Excused, 17MAR")
        XCTAssertEqual(absenceTitle(row("tdy", "2026-03-10", "")), "TDY, from 10MAR")
    }

    func testDatePickerDaysAreTheOrganizations() {
        // The phone's own zone never enters into it: a day goes to a Date and back.
        for zone in ["America/Chicago", "Pacific/Kiritimati", "Pacific/Pago_Pago", "Europe/Berlin"] {
            let duty = DutyDay(timeZoneIdentifier: zone)
            for day in ["2026-03-08", "2026-11-01", "2026-12-31", "2028-02-29"] {
                XCTAssertEqual(duty.date(from: day).map(duty.string(for:)), day, zone)
            }
        }
        let duty = DutyDay(timeZoneIdentifier: "America/Chicago")
        XCTAssertNil(duty.date(from: ""))
        XCTAssertNil(duty.date(from: "2026-02-30"))
        XCTAssertEqual(duty.label(for: "2026-03-17"), "Tuesday 17 Mar")
    }
}
