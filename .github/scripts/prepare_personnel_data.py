"""Build-only staffing/call join, independent of the legacy publisher's host.

It leaves the unit leaderboards and calendar files alone. Only public, retained
incident records and the explicit operational staffing allowlist are joined.
"""
import datetime as dt
import json
from pathlib import Path
import re
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import personnel_ledger as ledger
from unit_call_intervals import merge_interval, retain_timeline_call, segments as interval_segments


def live_shift(period):
    meta = period.get("meta") or {}
    if meta.get("shift_start"):
        day = meta["shift_start"][:10]
    else:
        match = re.search(r"(\d{2}/\d{2}/\d{2})", meta.get("shift_date") or "")
        if not match:
            return None, None
        day = str(dt.datetime.strptime(match[1], "%m/%d/%y").date())
    result = {"calls": {}, "call_events": {}, "call_intervals": {}, "counted_calls": []}
    for row in period.get("rows", []):
        unit = ledger.normalize_unit(row.get("unit"))
        result["calls"][unit] = int(row.get("calls") or 0)
        for call in row.get("call_timeline", []):
            retain_timeline_call(result, unit, call)
    result["counted_calls"] = sorted(result["call_events"])
    return day, result


def restore_unit_segments(period, archive):
    """Render retained rejoin segments without changing a unit's call count."""
    for row in period.get("rows", []):
        unit = ledger.normalize_unit(row.get("unit"))
        timeline = row.get("call_timeline", [])
        changed = False
        for key, interval in archive.get("call_intervals", {}).items():
            incident, raw_unit = key.rsplit("|", 1)
            parts = interval_segments(interval)
            if ledger.normalize_unit(raw_unit) != unit or len(parts) < 2:
                continue
            original = next((r for r in timeline if str(r.get("incident_id")) == incident), None)
            if original is None:
                continue
            timeline = [r for r in timeline if str(r.get("incident_id")) != incident]
            for part in parts:
                start, end = ledger.timestamp(part.get("start")), ledger.timestamp(part.get("end"))
                known = bool(start and end and end >= start and not part.get("unit_duration_unavailable"))
                timeline.append({**original, **part, "incident_id": incident,
                                 "duration_known": known,
                                 "duration_sec": round((end-start).total_seconds(), 1) if known else None})
            changed = True
        if not changed:
            continue
        timeline.sort(key=lambda r: (r.get("start", ""), str(r.get("incident_id", ""))))
        row["call_timeline"] = timeline
        ranges, completed, open_calls = [], {}, set()
        for record in timeline:
            incident = str(record.get("incident_id"))
            if record.get("ongoing"):
                open_calls.add(incident)
            start, end = ledger.timestamp(record.get("start")), ledger.timestamp(record.get("end"))
            if record.get("duration_known") and start and end:
                ranges.append((start, end))
                if not record.get("ongoing"):
                    completed[incident] = completed.get(incident, 0) + max(0, (end-start).total_seconds())
        if all(r.get("duration_known") for r in timeline):
            row["active_seconds"] = round(ledger.merge_seconds(ranges), 1)
            row["activity_duration_exact"] = True
            row["utilization_pct"] = round(min(100, row["active_seconds"] / 86400 * 100), 1)
        finished = [seconds for incident, seconds in completed.items() if incident not in open_calls]
        if finished:
            row["avg_min"] = round(sum(finished) / len(finished) / 60, 1)
            row["max_min"] = round(max(finished) / 60, 1)
        period.setdefault("meta", {})["unit_rejoin_display"] = "segments-v1"


def prepare_data(root=Path("docs")):
    root = Path(root)
    if not (root / "staffing/index.json").exists():
        return {"skipped": "staffing_not_published"}
    ledger.STAFFING = root.resolve() / "staffing"
    payload = ledger.read_json(root / "data.json")
    day, live = live_shift(payload.get("today") or {})
    if day is None:
        raise ValueError("Live leaderboard shift date is not established")
    current = dt.date.fromisoformat(day)
    daily = {}
    # Recover unit totals from the current source, not the empty placeholder
    # shift_stats files tracked in the legacy repository.
    for period in ("rolling_year", "year", "month", "week"):
        for unit, rows in payload.get("details", {}).get("units", {}).get(period, {}).items():
            for row in rows:
                date = row.get("date")
                if not date:
                    continue
                record = daily.setdefault(date, {"calls": {}, "call_events": {}, "call_intervals": {}, "counted_calls": []})
                record["calls"][ledger.normalize_unit(unit)] = int(row.get("calls") or 0)
    for path in (root / "call_archive").glob("shift_stats_????-??-??.json"):
        date = path.stem.removeprefix("shift_stats_")
        recovered = ledger.read_json(path)
        if not recovered.get("recovery") or recovered["recovery"].get("date") != date:
            raise ValueError("Unverified call archive refused")
        current_totals = daily.get(date, {}).get("calls")
        daily[date] = recovered
        if current_totals:
            daily[date]["calls"] = current_totals
    for period in ("prior", "today"):
        date, record = live_shift(payload.get(period) or {})
        if date:
            publication = payload.get(period, {}).get("updated") or payload.get("today", {}).get("updated")
            prior_publication = daily.get(date, {}).get("recovery", {}).get("publication")
            if not prior_publication or not publication or ledger.timestamp(publication) >= ledger.timestamp(prior_publication):
                # Older publications may have observed a prior stint which the
                # legacy collector overwrote when this unit rejoined the call.
                for key, interval in record["call_intervals"].items():
                    previous = daily.get(date, {}).get("call_intervals", {}).get(key)
                    if previous and previous.get("duration_scope", "unit") == "unit":
                        record["call_intervals"][key] = merge_interval(previous, interval)
                restore_unit_segments(payload[period], record)
                record["recovery"] = {"date": date, "source": "live_public_timeline", "publication": publication,
                                       "unit_calls": sum(record["calls"].values()), "incident_records": len(record["call_events"])}
                daily[date] = record
                archive = root / "call_archive" / ("shift_stats_" + date + ".json")
                archive.parent.mkdir(parents=True, exist_ok=True)
                archive.write_text(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    with tempfile.TemporaryDirectory(prefix="ppfd-personnel-") as directory:
        stats = Path(directory)
        for date, record in daily.items():
            (stats / ("shift_stats_" + date + ".json")).write_text(json.dumps(record), encoding="utf-8")
        now = dt.datetime.combine(current, dt.time(12))
        ledger.apply_exact_history(payload, stats, now, root / "data.json")
    summary = payload["personnel_history"]
    summary["built_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    summary["source_updated"] = payload.get("today", {}).get("updated")
    health = payload["backfill_health"]
    health["latest_roster_date"] = day
    health["roster_lag_days"] = 0
    health["latest_personnel_date"] = day
    health["personnel_lag_days"] = 0
    health["missing_roster_days"] = summary["missing_roster_dates"]
    health["missing_roster_days_count"] = len(summary["missing_roster_dates"])
    history = ledger.read_json(root / "personnel_calls.json")
    missing = [row["date"] for row in history["coverage"] if row.get("missing_stats") or row.get("missing_call_records") or row.get("unattributed") or not row.get("roster_complete")]
    health["missing_personnel_days"] = missing
    health["missing_personnel_days_count"] = len(missing)
    if payload.get("yearly_summary"):
        yearly = payload["yearly_summary"]
        yearly["personnel_total_calls"] = sum(row["total_calls"] for row in payload["personnel"]["year"]["rows"])
        yearly["personnel_partial"] = not summary["complete"]
        yearly["personnel_available_end"] = day
    for check in payload.get("integrity_checks", {}).get("checks", []):
        period = check.get("period")
        if period in payload["personnel"]:
            count = sum(row["total_calls"] for row in payload["personnel"][period]["rows"])
            check["personnel_total_calls"] = count
            check["difference_calls"] = count - int(check.get("unit_total_calls") or 0)
            check["personnel_to_unit_ratio"] = round(count/check["unit_total_calls"], 2) if check.get("unit_total_calls") else None
            check["personnel_partial"] = not summary["complete"]
            check["status"] = "partial" if not summary["complete"] else "ok"
    payload.setdefault("integrity_checks", {})["status"] = "partial" if not summary["complete"] else "ok"
    (root / "data.json").write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    from roster_continuity import display_bundle
    roster = display_bundle(root, ledger, current)
    (root / "roster_units.json").write_text(json.dumps(roster, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    print(json.dumps({"personnel_build": summary}, ensure_ascii=False))
    return summary


if __name__ == "__main__":
    prepare_data()

