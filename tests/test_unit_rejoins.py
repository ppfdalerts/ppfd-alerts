"""Reproduce the R33 leave/rejoin failure without importing the alert service."""
import ast
from collections import defaultdict
import datetime as dt
import importlib.util
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from unit_call_intervals import completed_seconds, has_completed_segment, merge_interval, segments


def collector(tmp_path):
    names = {"_call_times_load", "_call_events_load", "_call_intervals_load", "_interval_has_unit_duration",
             "_stats_save", "_record_completed_duration", "_finish_active_call", "_claim_unit_call"}
    tree = ast.parse((ROOT / "ppfd_groupme_alerts_v1.py").read_text())
    module = ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names], type_ignores=[])
    scope = {"datetime": dt, "json": json, "os": __import__("os"), "defaultdict": defaultdict,
             "merge_interval": merge_interval, "completed_seconds": completed_seconds,
             "has_completed_segment": has_completed_segment,
             "RECORDING_VERSION": "unit-rejoins-v1", "interval_segments": segments,
             "WATCH_SET": {"R33"}, "SHIFT_DT": dt.datetime(2026, 12, 1, 7),
             "STATS_FN": str(tmp_path / "shift_stats_2026-12-01.json"), "ACTIVE": {}, "LAST_FINISHED": {},
             "COUNTED_CALLS": set(), "CALL_INTERVALS": {}, "CALL_TIMES": defaultdict(list), "CALL_EVENTS": {},
             "PERSONNEL_NAMES": {}, "P_STATS_FN": str(tmp_path / "personnel.json"),
             "log": lambda message: (_ for _ in ()).throw(AssertionError(message))}
    for name in ("CALLS", "DUR_SEC", "MAX_SEC", "DURATION_KNOWN_CALLS", "AFTER_0000", "TRANSPORTING_COUNT",
                 "AT_HOSPITAL_COUNT", "RIDE_IN_COUNT", "P_CALLS", "P_DUR_SEC", "P_MAX_SEC", "P_AFTER_0000",
                 "P_TRANSPORTING_COUNT", "P_AT_HOSPITAL_COUNT", "P_RIDE_IN_COUNT"):
        scope[name] = defaultdict(int)
    scope["_pstats_save"] = lambda *args: None
    exec(compile(module, str(ROOT / "ppfd_groupme_alerts_v1.py"), "exec"), scope)
    return scope


def persist(c):
    c["_stats_save"](c["STATS_FN"], c["CALLS"], c["DUR_SEC"], c["AFTER_0000"], c["MAX_SEC"],
                     duration_known_calls=c["DURATION_KNOWN_CALLS"], counted_calls=c["COUNTED_CALLS"])
    return json.loads(Path(c["STATS_FN"]).read_text())


def stint(start, end=None):
    return {"start": "2026-12-01T" + start, "end": "2026-12-01T" + end if end else None,
            "ongoing": end is None, "source": "live_911", "duration_scope": "unit"}


def test_rejoin_is_saved_as_live_without_losing_the_first_stint(tmp_path):
    c = collector(tmp_path)
    key = "6196748|R33"
    c["CALLS"]["R33"] = 1
    c["COUNTED_CALLS"].add(key)
    c["CALL_INTERVALS"][key] = stint("15:25:55", "15:27:53")
    c["ACTIVE"][("6196748", "R33")] = {"start": dt.datetime(2026, 12, 1, 15, 29, 12),
                                          "stats_date": dt.date(2026, 12, 1)}
    for _ in range(3):
        saved = persist(c)
        interval = saved["call_intervals"][key]
        assert interval.get("ongoing") is True
        assert len(segments(interval)) == 2
        assert segments(interval)[0]["end"].endswith("15:27:53")
        assert saved["calls"]["R33"] == 1 and saved["counted_calls"] == [key]


def test_complete_rejoin_keeps_one_credit_and_one_known_call(tmp_path):
    c = collector(tmp_path)
    iid, uid = "6196748", "R33"
    assert c["_claim_unit_call"](iid, uid)
    for start, end in (("15:25:55", "15:27:53"), ("15:29:12", "16:53:55")):
        assert c["_claim_unit_call"](iid, uid) is False
        rec = {"incident_id": iid, "start": dt.datetime.fromisoformat("2026-12-01T" + start),
               "stats_date": dt.date(2026, 12, 1), "events": []}
        c["ACTIVE"][(iid, uid)] = rec
        persist(c)
        assert c["_finish_active_call"]((iid, uid), dt.datetime.fromisoformat("2026-12-01T" + end))
    result = persist(c)
    assert result["calls"][uid] == 1
    assert result["counted_calls"] == [iid + "|" + uid]
    assert result["duration_known_calls"][uid] == 1
    assert result["dur_sec"][uid] == 118 + 5083
    assert result["max_sec"][uid] == 5201
    assert completed_seconds(result["call_intervals"][iid + "|" + uid]) == 5201
    restarted = collector(tmp_path)
    restarted["CALLS"].update(result["calls"])
    restarted["COUNTED_CALLS"].update(result["counted_calls"])
    assert restarted["_claim_unit_call"](iid, uid) is False
    assert restarted["CALLS"][uid] == 1


def test_chart_and_archive_preserve_two_bars_but_one_call(tmp_path):
    from generate_leaderboard import _daily_call_activity
    path = tmp_path / "shift_stats_2026-12-01.json"
    interval = merge_interval(stint("15:25:55", "15:27:53"), stint("15:29:12"))
    path.write_text(json.dumps({"calls": {"R33": 1}, "dur_sec": {"R33": 118},
                               "call_events": {"a|R33": {"timestamp": "2026-12-01T15:25:55"}},
                               "call_intervals": {"a|R33": interval}}))
    rows = _daily_call_activity(tmp_path, dt.date(2026, 12, 1), dt.datetime(2026, 12, 1, 15, 39, 12))["R33"]
    assert len(rows["records"]) == 2 and rows["records"][1]["ongoing"]
    assert rows["active_seconds"] == 718
    spec = importlib.util.spec_from_file_location("rejoin_build", ROOT / ".github/scripts/prepare_personnel_data.py")
    build = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(build)
    day, archive = build.live_shift({"meta": {"shift_start": "2026-12-01T07:00:00"},
                                    "rows": [{"unit": "R33", "calls": 1, "call_timeline": rows["records"]}]})
    assert archive["calls"]["R33"] == 1 and archive["counted_calls"] == ["a|R33"]
    assert len(segments(archive["call_intervals"]["a|R33"])) == 2
    build.restore_unit_segments(period := {"rows": [{"unit": "R33", "calls": 1,
                                "call_timeline": [rows["records"][-1]]}]}, archive)
    assert len(period["rows"][0]["call_timeline"]) == 2
    assert period["rows"][0]["calls"] == 1
    assert period["rows"][0]["active_seconds"] == 718
    build.restore_unit_segments(period, archive)
    assert len(period["rows"][0]["call_timeline"]) == 2


def test_same_person_on_rejoins_and_multiple_units_receives_one_point():
    import personnel_ledger as ledger
    day = dt.date(2026, 12, 1)
    def employee(pid, begin="07:30:00", finish="19:30:00"):
        return {"id": pid, "name": "Test " + pid, "start": f"{day}T{begin}-05:00",
                "end": f"{day}T{finish}-05:00", "status": "APPROVED"}
    roster = {"date": str(day), "complete": True, "operational_only": True,
              "units": [{"unit_code": "R33", "entries": [employee("1"), employee("2", "15:29:00")]},
                        {"unit_code": "T33", "entries": [employee("1", "15:28:00", "15:29:00")]}]}
    roster["units"][0]["entries"][0]["end"] = f"{day}T15:28:00-05:00"
    roster["units"][0]["entries"].append(employee("1", "15:29:00"))
    data = {"calls": {"R33": 1, "T33": 1}, "counted_calls": ["a|R33", "a|T33"],
            "call_events": {"a|R33": {"timestamp": f"{day}T15:25:55"},
                            "a|T33": {"timestamp": f"{day}T15:28:30"}},
            "call_intervals": {"a|R33": merge_interval(stint("15:25:55", "15:27:53"), stint("15:29:12", "15:39:12"))}}
    result = ledger.attribute(day, data, [roster])
    assert result["people"]["1"]["count"] == result["people"]["2"]["count"] == 1
    assert result["people"]["1"]["calls"][0]["units"] == ["R33", "T33"]
    assert result["people"]["1"]["dur_sec"] == 718
    assert result["people"]["2"]["dur_sec"] == 600
    assert result["coverage"]["timed_unit_calls"] == result["coverage"]["attributed_unit_calls"] == 2


def test_repeated_archive_merge_preserves_both_stints_and_one_key():
    from unit_call_intervals import retain_timeline_call
    archive = {"calls": {"R33": 1}, "call_events": {}, "call_intervals": {}}
    first = {"incident_id": "a", "duration_known": True, **stint("15:25:55", "15:27:53")}
    second = {"incident_id": "a", "duration_known": True, **stint("15:29:12", "16:53:55")}
    for _ in range(3):
        retain_timeline_call(archive, "R33", first)
        retain_timeline_call(archive, "R33", second)
    assert len(archive["call_events"]) == len(archive["call_intervals"]) == 1
    assert len(segments(archive["call_intervals"]["a|R33"])) == 2
    assert completed_seconds(archive["call_intervals"]["a|R33"]) == 5201
    assert archive["calls"]["R33"] == 1


def test_unknown_restart_gap_is_never_fabricated_as_activity():
    interval = merge_interval(stint("15:25:55"), stint("15:29:12"))
    first, second = segments(interval)
    assert first["ongoing"] is False and first["end"] is None
    assert first["unit_duration_unavailable"] is True
    assert second["ongoing"] is True
    assert completed_seconds(interval) == 0
