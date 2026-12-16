"""Bounded operational calendar; never an input to the frozen research trial.

NYSE published 2026–2027 cash-equity holidays and early closes:
https://www.nyse.com/trade/hours-calendars
No inferred years, network downloads, or dependency on broker schedule availability.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from insider_alerts.execution.errors import IbkrExecutionError

NEW_YORK = ZoneInfo("America/New_York")
SOURCE = "NYSE-published-2026-v1"
SOURCE_THROUGH_2027 = "NYSE-published-2026-2027-v1"
SOURCE_PDF_SHA256 = "70f5577eb43e60a9dbbecaae3cec23d0f02028c05c7f175013bb3e97816d394f"
HOLIDAY_NOTICE_SHA256 = "76775c27848d19dc15d7cac8927f6e85f63605aa715fe5401ed486aa722e1d23"
CORE_HOURS_SHA256 = "3960e64cd7c9581c2e7a6d3f602342344eba1fac7b7476d51ddabb32b343fe11"
PUBLISHED_CALENDAR_START = date(2026, 1, 1)
PUBLISHED_CALENDAR_END = date(2027, 12, 31)
MANAGEMENT_RECOVERY_START = date(2026, 10, 1)
ENTRY_RENEWAL_START = date(2026, 10, 15)
FALLBACK_ENTRY_EXPIRY = date(2027, 1, 1)
FALLBACK_ENTRY_2027_EXPIRY = date(2028, 1, 1)
ENTRY_HORIZON_LIMIT = date(2027, 12, 31)
PROJECTION_MANAGEMENT_ONLY = "calendar_future_projection_management_only"
_EXTENDED_HOURS_ROLLOUT = date(2026, 12, 6)


def entry_approval(day: date) -> str | None:
    """Explicit half-open approvals; never retroactively fill the October gap."""
    if day < MANAGEMENT_RECOVERY_START:
        return "original-2026-09"
    if ENTRY_RENEWAL_START <= day < FALLBACK_ENTRY_EXPIRY:
        return "renewal-2026-10-15"
    if FALLBACK_ENTRY_EXPIRY <= day < FALLBACK_ENTRY_2027_EXPIRY:
        return "renewal-2027-01-01"
    return None


def entry_approval_expiry(day: date) -> date:
    if day < ENTRY_RENEWAL_START:
        return MANAGEMENT_RECOVERY_START
    if day < FALLBACK_ENTRY_EXPIRY:
        return FALLBACK_ENTRY_EXPIRY
    return FALLBACK_ENTRY_2027_EXPIRY


HOLIDAYS = frozenset(
    date.fromisoformat(value)
    for value in (
        "2026-01-01",
        "2026-01-19",
        "2026-02-16",
        "2026-04-03",
        "2026-05-25",
        "2026-06-19",
        "2026-07-03",
        "2026-09-07",
        "2026-11-26",
        "2026-12-25",
    )
)
EARLY_CLOSES = frozenset((date(2026, 11, 27), date(2026, 12, 24)))
HOLIDAYS_2027 = frozenset(
    date.fromisoformat(value)
    for value in (
        "2027-01-01",
        "2027-01-18",
        "2027-02-15",
        "2027-03-26",
        "2027-05-31",
        "2027-06-18",
        "2027-07-05",
        "2027-09-06",
        "2027-11-25",
        "2027-12-24",
    )
)
EARLY_CLOSES_2027 = frozenset((date(2027, 11, 26),))
PUBLISHED_HOLIDAYS = HOLIDAYS | HOLIDAYS_2027
PUBLISHED_EARLY_CLOSES = EARLY_CLOSES | EARLY_CLOSES_2027
CALENDAR_SHA256 = hashlib.sha256(
    json.dumps(
        {
            "source": SOURCE,
            "source_pdf_sha256": SOURCE_PDF_SHA256,
            "holidays": sorted(map(str, HOLIDAYS)),
            "early_closes": sorted(map(str, EARLY_CLOSES)),
            "open": "09:30",
            "close": "16:00",
            "early_close": "13:00",
            "zone": NEW_YORK.key,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
).hexdigest()
CALENDAR_THROUGH_2027_SHA256 = hashlib.sha256(
    json.dumps(
        {
            "source": SOURCE_THROUGH_2027,
            "calendar_2026_sha256": CALENDAR_SHA256,
            "holiday_notice_sha256": HOLIDAY_NOTICE_SHA256,
            "core_hours_sha256": CORE_HOURS_SHA256,
            "holidays_2027": sorted(map(str, HOLIDAYS_2027)),
            "early_closes_2027": sorted(map(str, EARLY_CLOSES_2027)),
            "through": PUBLISHED_CALENDAR_END.isoformat(),
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
).hexdigest()


def has_published_hours(day: date) -> bool:
    return PUBLISHED_CALENDAR_START <= day <= PUBLISHED_CALENDAR_END


def bounds(day: date) -> tuple[datetime, datetime] | None:
    if not has_published_hours(day):
        raise IbkrExecutionError("CALENDAR_UNSUPPORTED_YEAR")
    if day.weekday() >= 5 or day in PUBLISHED_HOLIDAYS:
        return None
    return (
        datetime.combine(day, time(9, 30), NEW_YORK),
        datetime.combine(day, time(13) if day in PUBLISHED_EARLY_CLOSES else time(16), NEW_YORK),
    )


def calendar_dates(around: datetime, count: int) -> list[date]:
    if around.tzinfo is None or not 60 <= count <= 365:
        raise IbkrExecutionError("CALENDAR_INVALID_REQUEST")
    end = around.astimezone(NEW_YORK).date() + timedelta(days=45)
    start = end - timedelta(days=count - 1)
    today = around.astimezone(NEW_YORK).date()
    if not has_published_hours(today) or not has_published_hours(start):
        raise IbkrExecutionError("CALENDAR_UNSUPPORTED_RANGE")
    # Bound the published horizon independently of entry authorization. Entry
    # gates require the entire holding period; management may use a shorter tail.
    end = min(end, PUBLISHED_CALENDAR_END)
    count = (end - start).days + 1
    return [day for offset in range(count) if bounds(day := start + timedelta(days=offset))]


def _copied_extended_hours_date(
    rows: list[str], trading_hours: str, required_through: date, latest: date,
) -> date | None:
    """Identify the documented 23-hour tail copied from the same contract details."""
    if len(rows) < 2 or not 0 < len(trading_hours) <= 4096:
        return None
    extended = rows[-1]
    match = re.fullmatch(r"([0-9]{8}):2100-([0-9]{8}):2000", extended)
    trading_rows = trading_hours.split(";")
    if (
        match is None
        or not rows[-2].startswith(f"{match[1]}:")
        or trading_rows[-1] != extended
        or trading_rows.count(extended) != 1
    ):
        return None
    start = datetime.strptime(match[1], "%Y%m%d").date()
    end = datetime.strptime(match[2], "%Y%m%d").date()
    if (
        not required_through < start < end <= latest
        or end != start + timedelta(days=1)
        or any(bounds(day) is None or day in PUBLISHED_EARLY_CLOSES for day in (start, end))
    ):
        return None
    return start


def _session_label(session: tuple[datetime, datetime] | None) -> str:
    """Format parsed Eastern bounds, preserving both dates for overnight intervals."""
    if session is None:
        return "CLOSED"
    opens, closes = session
    return f"{opens:%Y%m%dT%H%M}/{closes:%Y%m%dT%H%M}"


def validate_contract_hours(
    details: Any, contract: Any, around: datetime, *, allow_extended_hours_tail: bool = False,
) -> dict[str, str]:
    """Accept a fresh request's exact SPY RTH agreement, including closed dates.

    Missing dates are unknown, not closed. Broker identity, timezone, duplicate dates,
    multi-interval sessions, and today's/next-session coverage are fail-closed.
    A complete native projection recovery may classify one known trailing record.
    """
    if not isinstance(details, list) or len(details) != 1:
        raise IbkrExecutionError("CALENDAR_CONTRACT_DETAILS_UNAVAILABLE")
    item = details[0]
    actual = getattr(item, "contract", None)
    if (
        not isinstance(getattr(contract, "conId", None), int)
        or isinstance(contract.conId, bool)
        or contract.conId <= 0
        or getattr(actual, "conId", None) != contract.conId
        or getattr(actual, "symbol", None) != "SPY"
        or getattr(actual, "secType", None) != "STK"
        or getattr(actual, "currency", None) != "USD"
        or getattr(item, "timeZoneId", None) not in {"US/Eastern", "America/New_York"}
    ):
        raise IbkrExecutionError("CALENDAR_CONTRACT_IDENTITY_OR_ZONE_MISMATCH")
    text = getattr(item, "liquidHours", None)
    if not isinstance(text, str) or not text or len(text) > 4096:
        raise IbkrExecutionError("CALENDAR_LIQUID_HOURS_UNAVAILABLE")
    # Malformed Unicode must not mask the calendar error while hashing rejected input.
    hours_sha256 = hashlib.sha256(text.encode(errors="surrogatepass")).hexdigest()

    def malformed(reason: str) -> IbkrExecutionError:
        return IbkrExecutionError(
            f"CALENDAR_MALFORMED_LIQUID_HOURS reason={reason} hours_sha256={hours_sha256}"
        )

    observed: dict[date, tuple[datetime, datetime] | None] = {}
    unvalidated: list[str] = []
    all_days: set[date] = set()
    today = around.astimezone(NEW_YORK).date()
    coverage_end = PUBLISHED_CALENDAR_END
    if not has_published_hours(today):
        raise IbkrExecutionError("CALENDAR_UNSUPPORTED_YEAR")
    next_open = today
    while next_open <= coverage_end and bounds(next_open) is None:
        next_open += timedelta(days=1)
    # On an open day require the following open date too, not just today's stale hours.
    if next_open == today:
        next_open += timedelta(days=1)
        while next_open <= coverage_end and bounds(next_open) is None:
            next_open += timedelta(days=1)
    next_open = min(next_open, coverage_end)
    required = {today + timedelta(days=i) for i in range((next_open - today).days + 1)}
    trading_hours = getattr(item, "tradingHours", None)
    rows = text.split(";")
    extended_row = ""
    try:
        extended_date = None
        if (
            allow_extended_hours_tail
            and today >= _EXTENDED_HOURS_ROLLOUT
            and isinstance(trading_hours, str)
        ):
            extended_date = _copied_extended_hours_date(
                rows, trading_hours, next_open, min(coverage_end, today + timedelta(days=14)),
            )
            if extended_date is not None:
                extended_row = rows.pop()
        for entry in rows:
            if re.fullmatch(r"\d{8}:(?:CLOSED|\d{4}-\d{8}:\d{4})", entry, re.ASCII) is None:
                raise malformed("invalid_syntax")
            day_text, hours = entry.split(":", 1)
            day = datetime.strptime(day_text, "%Y%m%d").date()
            if abs((day - around.astimezone(NEW_YORK).date()).days) > 14:
                raise malformed("outside_window")
            if day in all_days:
                raise malformed("duplicate_date")
            all_days.add(day)
            if hours == "CLOSED":
                actual_bounds = None
            else:
                start_text, end_text = entry.split("-", 1)
                opens = datetime.strptime(start_text, "%Y%m%d:%H%M").replace(tzinfo=NEW_YORK)
                closes = datetime.strptime(end_text, "%Y%m%d:%H%M").replace(tzinfo=NEW_YORK)
                actual_bounds = (opens, closes)
            if day > coverage_end and MANAGEMENT_RECOVERY_START <= today <= coverage_end:
                # Preserve management at the end of published coverage. The
                # independent holding-horizon gate blocks buys beyond it.
                unvalidated.append(str(day))
                continue
            expected_bounds = bounds(day)
            if actual_bounds != expected_bounds:
                shared_tail = (
                    isinstance(trading_hours, str)
                    and 0 < len(trading_hours) <= 4096
                    and text.rsplit(";", 1)[-1] == trading_hours.rsplit(";", 1)[-1] == entry
                )
                raise IbkrExecutionError(
                    f"CALENDAR_BROKER_HOURS_DISAGREEMENT:{day}"
                    f" expected_et={_session_label(expected_bounds)}"
                    f" observed_et={_session_label(actual_bounds)}"
                    f" shared_tail={shared_tail} hours_sha256={hours_sha256}"
                )
            observed[day] = actual_bounds
        if extended_date is not None and (
            observed.get(extended_date) is None or max(all_days) != extended_date
        ):
            raise malformed("invalid_tail_position")
    except (ValueError, TypeError):
        raise malformed("invalid_datetime") from None
    if missing := required - observed.keys():
        raise IbkrExecutionError(
            "CALENDAR_BROKER_HOURS_STALE_OR_INCOMPLETE"
            f" first_missing={min(missing)} hours_sha256={hours_sha256}"
        )
    receipt = {
        "hours_sha256": hours_sha256,
        "hours_first_date": str(min(observed)),
        "hours_last_date": str(max(observed)),
        "validated_at_utc": around.astimezone(UTC).isoformat(),
        "unvalidated_future_dates": ",".join(unvalidated),
    }
    if extended_row and isinstance(trading_hours, str):
        try:
            trading_digest = hashlib.sha256(trading_hours.encode()).hexdigest()
        except UnicodeEncodeError:
            raise IbkrExecutionError("CALENDAR_MALFORMED_TRADING_HOURS") from None
        receipt.update(
            extended_trading_hours_row=extended_row,
            trading_hours_sha256=trading_digest,
        )
    return receipt


def parse_native_schedule(schedule: Any) -> list[tuple[date, datetime, datetime]]:
    """Validate every row's structure, including extras outside the request window."""
    if getattr(schedule, "timeZone", None) not in {"US/Eastern", "America/New_York"}:
        raise IbkrExecutionError("CALENDAR_SCHEDULE_ZONE_INVALID")
    rows = getattr(schedule, "sessions", None)
    if not isinstance(rows, list) or not rows:
        raise IbkrExecutionError("CALENDAR_SCHEDULE_MALFORMED")
    found: set[date] = set()
    parsed: list[tuple[date, datetime, datetime]] = []
    stamp = r"[0-9]{8}-[0-9]{2}:[0-9]{2}:[0-9]{2}"
    try:
        for row in rows:
            ref, start, end = row.refDate, row.startDateTime, row.endDateTime
            if not (
                re.fullmatch(r"[0-9]{8}", ref)
                and re.fullmatch(stamp, start)
                and re.fullmatch(stamp, end)
            ):
                raise ValueError("invalid schedule date or time syntax")
            day = datetime.strptime(ref, "%Y%m%d").date()
            opens = datetime.strptime(start, "%Y%m%d-%H:%M:%S").replace(tzinfo=NEW_YORK)
            closes = datetime.strptime(end, "%Y%m%d-%H:%M:%S").replace(tzinfo=NEW_YORK)
            if (
                day.weekday() >= 5
                or opens.date() != day
                or closes.date() != day
                or opens.time() != time(9, 30)
                or closes.time() not in {time(13), time(16)}
                or day in found
            ):
                raise IbkrExecutionError(f"CALENDAR_SCHEDULE_DISAGREEMENT:{day}")
            found.add(day)
            parsed.append((day, opens, closes))
    except (AttributeError, ValueError, TypeError) as exc:
        raise IbkrExecutionError("CALENDAR_SCHEDULE_MALFORMED") from exc
    return parsed


def native_contradictions(
    rows: list[tuple[date, datetime, datetime]],
) -> dict[date, str]:
    """Classify known-calendar disagreements; do not treat them as valid sessions."""
    disagreements: dict[date, str] = {}
    for day, opens, closes in rows:
        if not has_published_hours(day) or bounds(day) == (opens, closes):
            continue
        kind = "OTHER"
        if day in PUBLISHED_HOLIDAYS and closes.time() == time(16):
            kind = "HOLIDAY_PROJECTED_OPEN"
        elif day in PUBLISHED_EARLY_CLOSES and closes.time() == time(16):
            kind = "EARLY_CLOSE_PROJECTED_REGULAR"
        elif closes.time() == time(13):
            kind = (
                "HOLIDAY_PROJECTED_SHORT_SESSION" if day in PUBLISHED_HOLIDAYS
                else "REGULAR_PROJECTED_EARLY_CLOSE"
            )
        disagreements[day] = kind
    return disagreements


def validate_native_schedule(schedule: Any, expected: list[date] | None = None) -> list[date]:
    rows = parse_native_schedule(schedule)
    disagreements = native_contradictions(rows)
    if disagreements:
        raise IbkrExecutionError(f"CALENDAR_SCHEDULE_DISAGREEMENT:{next(iter(disagreements))}")
    found = sorted(day for day, _, _ in rows)
    if expected is not None and found != expected:
        raise IbkrExecutionError("CALENDAR_SCHEDULE_COVERAGE_MISMATCH")
    return found


def validate_future_projection_recovery(
    schedule: Any, around: datetime, count: int,
) -> dict[str, str]:
    """Reject a narrowly classified future projection, not the published calendar.

    The caller must separately require live authorization and fresh contract hours.
    All requested sessions through today must exist and agree. The legacy
    projection path requires complete future coverage too. A future short
    session plus future omissions qualifies only for management. Returned
    evidence describes rejected data, not a corrected historical observation.
    """
    today = around.astimezone(NEW_YORK).date()
    # Management authority survives entry expiry. Entry approval is separately
    # evaluated by the broker gate, including the explicit October renewal.
    if not MANAGEMENT_RECOVERY_START <= today <= PUBLISHED_CALENDAR_END:
        raise IbkrExecutionError("CALENDAR_PROJECTION_RECOVERY_NOT_AUTHORIZED")
    expected = calendar_dates(around, count)
    rows = parse_native_schedule(schedule)
    disagreements = native_contradictions(rows)
    allowed = {"HOLIDAY_PROJECTED_OPEN", "EARLY_CLOSE_PROJECTED_REGULAR"}
    shifted = {"REGULAR_PROJECTED_EARLY_CLOSE", "HOLIDAY_PROJECTED_SHORT_SESSION"}
    kinds = set(disagreements.values())
    found = {day for day, _, _ in rows}
    missing = set(expected) - found
    # The November feed combined future short sessions with omitted valid dates.
    # Recover existing positions only. A lone anomalous row or a legacy
    # projection with a coverage gap is still outside the authorized path.
    window_end = min(today + timedelta(days=45), PUBLISHED_CALENDAR_END)
    management_only = bool(missing) and any(
        today < day <= window_end and kind in shifted for day, kind in disagreements.items()
    )
    if (
        not disagreements
        or any(day <= today for day in disagreements)
        or not kinds <= (allowed | shifted if management_only else allowed)
    ):
        raise IbkrExecutionError("CALENDAR_PROJECTION_RECOVERY_NOT_ELIGIBLE")
    past_count = sum(day < today for day in expected)
    if past_count < 20 or (missing and (not management_only or min(missing) <= today)):
        raise IbkrExecutionError("CALENDAR_SCHEDULE_COVERAGE_MISMATCH")
    payload = {
        "zone": schedule.timeZone,
        "sessions": [
            (str(day), opens.isoformat(), closes.isoformat()) for day, opens, closes in rows
        ],
    }
    receipt = {
        "native_rejected_future_dates": ",".join(str(day) for day in sorted(disagreements)),
        "native_contradiction_kinds": json.dumps(
            {str(day): kind for day, kind in sorted(disagreements.items())}, sort_keys=True
        ),
        "native_schedule_sha256": hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest(),
        "native_past_sessions_validated": str(past_count),
    }
    if management_only:
        receipt.update(
            entry_basis=PROJECTION_MANAGEMENT_ONLY,
            native_missing_future_dates=", ".join(str(day) for day in sorted(missing)),
        )
    return receipt
