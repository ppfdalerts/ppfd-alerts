"""Observed unit activity segments; incident identity is independent of segments."""
from __future__ import annotations

import datetime as dt

RECORDING_VERSION = "unit-rejoins-v1"


def segments(interval):
    if not isinstance(interval, dict) or not interval:
        return []
    children = interval.get("segments")
    if not isinstance(children, list) or not children:
        return [dict(interval)]
    defaults = {k: v for k, v in interval.items()
                if k in ("source", "duration_scope", "unit_duration_unavailable")}
    return [{**defaults, **part} for part in children if isinstance(part, dict) and part.get("start")]


def _stamp(value):
    try:
        value = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        # The live feed's timestamps share the collector's local clock. Aware
        # records retain their offsets; naive records stay in that clock domain.
        return value.replace(tzinfo=dt.timezone.utc).timestamp() if value.tzinfo is None else value.timestamp()
    except (ValueError, TypeError, OverflowError):
        return None


def completed_seconds(interval):
    ranges = []
    for part in segments(interval):
        if part.get("ongoing") or part.get("unit_duration_unavailable"):
            continue
        if str(part.get("duration_scope", "unit")).lower() not in ("unit", ""):
            continue
        left, right = _stamp(part.get("start")), _stamp(part.get("end"))
        if left is not None and right is not None and right >= left:
            ranges.append((left, right))
    merged = []
    for left, right in sorted(ranges):
        if merged and left <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], right)
        else:
            merged.append([left, right])
    return round(sum(right - left for left, right in merged), 6)


def has_completed_segment(interval):
    return any(not p.get("ongoing") and not p.get("unit_duration_unavailable")
               and p.get("duration_scope", "unit") in ("unit", "")
               and _stamp(p.get("start")) is not None and _stamp(p.get("end")) is not None
               and _stamp(p["end"]) >= _stamp(p["start"]) for p in segments(interval))


def merge_interval(previous, incoming):
    """Add/update a stint by start identity, preserving gaps and prior stints."""
    parts = {str(p["start"]): p for p in segments(previous) if p.get("start")}
    for part in segments(incoming):
        if not part.get("start"):
            continue
        if part.get("ongoing"):
            # A process restart cannot establish the missing end of an older
            # open stint. Preserve an unknown marker instead of stretching it.
            for start, old in parts.items():
                if start != str(part["start"]) and old.get("ongoing") and not old.get("end"):
                    old.update(ongoing=False, unit_duration_unavailable=True,
                               duration_scope="unknown", source="live_911_orphaned")
        parts[str(part["start"])] = dict(part)
    ordered = sorted(parts.values(), key=lambda p: (_stamp(p.get("start")) or 0, str(p.get("start"))))
    if not ordered:
        return {}
    ongoing = any(p.get("ongoing") for p in ordered)
    ends = [p for p in ordered if _stamp(p.get("end")) is not None]
    result = {"start": ordered[0]["start"],
              "end": None if ongoing or not ends else max(ends, key=lambda p: _stamp(p["end"]))["end"],
              "ongoing": ongoing, "source": incoming.get("source") or "live_911",
              "duration_scope": "unit", "segments": ordered}
    if all(p.get("unit_duration_unavailable") or p.get("duration_scope") in ("unknown", "incident", "incident_wide")
           for p in ordered):
        result.update(duration_scope="unknown", unit_duration_unavailable=True)
    result["duration_sec"] = completed_seconds(result)
    return result


def retain_timeline_call(result, unit, call, source="live_public_timeline"):
    """Archive many timeline bars under one incident/unit counting key."""
    if not call.get("incident_id") or not call.get("start"):
        return
    key = str(call["incident_id"]) + "|" + unit
    event = {"timestamp": call["start"], "source": call.get("source") or source,
             "type": call.get("type"), "location": call.get("location")}
    previous = result["call_events"].get(key)
    if previous is None or (_stamp(event["timestamp"]) or 0) < (_stamp(previous["timestamp"]) or 0):
        result["call_events"][key] = event
    if call.get("duration_known") and not call.get("unit_duration_unavailable") and call.get("end"):
        part = {"start": call["start"], "end": call["end"], "duration_scope": "unit",
                "source": call.get("source") or source, "ongoing": bool(call.get("ongoing"))}
        result["call_intervals"][key] = merge_interval(result["call_intervals"].get(key), part)
