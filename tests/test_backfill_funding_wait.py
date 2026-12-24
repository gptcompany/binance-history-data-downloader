"""Monthly funding waits for publication like the daily series (network-infra#533)."""

import json
from datetime import date, datetime, timezone

from jsonschema import Draft202012Validator

# Observed Last-Modified of the October 2026 monthly funding archives.
OCTOBER_PUBLISHED = datetime(2026, 11, 1, 8, 26, 48, tzinfo=timezone.utc)


def run_cursor_on_funding(tmp_path, monkeypatch, capsys, now, absent, stamps):
    """Run the cursor on funding only; published archives are left out of execution."""
    import backfill_cursor as cursor

    make_plan = cursor.make_plan

    def plan(start, end, symbols, _types, intervals, **kwargs):
        planned = make_plan(
            start,
            end,
            symbols,
            ("fundingRate",),
            intervals,
            head=lambda key: None if any(month in key for month in absent) else 7,
            **kwargs,
        )
        planned["files"] = [item for item in planned["files"] if item["source"] is None]
        return planned

    monkeypatch.setattr(cursor, "make_plan", plan)
    inventory = tmp_path / "unavailable.json"
    inventory.write_text("[]")
    monkeypatch.setattr(cursor, "UNAVAILABLE", inventory)
    monkeypatch.setattr(
        cursor,
        "last_modified",
        lambda key: next((at for month, at in stamps.items() if month in key), None),
    )
    monkeypatch.setattr(cursor, "utc_now", lambda: now)
    code = cursor.main(
        ["--initial-date", "2026-11-30", "--data-root", str(tmp_path / "data")],
        today=now.date(),
    )
    return code, json.loads(capsys.readouterr().out)


def at(day, hour=3, minute=30):
    moment = date.fromisoformat(day)
    return datetime(
        moment.year, moment.month, moment.day, hour, minute, tzinfo=timezone.utc
    )


def test_first_of_month_run_waits_for_monthly_funding(tmp_path, monkeypatch, capsys):
    from scripts.cold_runner import RESULT

    code, result = run_cursor_on_funding(
        tmp_path,
        monkeypatch,
        capsys,
        at("2026-12-01"),
        absent=("2026-11",),
        stamps={"2026-10": OCTOBER_PUBLISHED},
    )
    Draft202012Validator(RESULT).validate(result)
    assert code == 0 and result["outcome"] == "complete"
    assert result["missing"] == 0 and result["not_yet_published"] == 2
    assert result["cursor"] == "2026-11-30"
    assert result["funding_publication_lag"] == {
        "reference": "2026-10",
        "seconds": 8 * 3600 + 26 * 60 + 48,
    }


def test_month_still_absent_past_observed_delay_is_missing(
    tmp_path, monkeypatch, capsys
):
    code, result = run_cursor_on_funding(
        tmp_path,
        monkeypatch,
        capsys,
        at("2026-12-02"),
        absent=("2026-11",),
        stamps={"2026-10": OCTOBER_PUBLISHED},
    )
    assert code == 1 and result["outcome"] == "incomplete"
    assert result["missing"] == 2 and result["not_yet_published"] == 0
    assert result["cursor"] == "2026-11-30"


def test_older_absent_month_stays_missing_on_first_of_month(
    tmp_path, monkeypatch, capsys
):
    code, result = run_cursor_on_funding(
        tmp_path,
        monkeypatch,
        capsys,
        at("2026-12-01"),
        absent=("2026-08", "2026-11"),
        stamps={"2026-10": OCTOBER_PUBLISHED},
    )
    assert code == 1 and result["outcome"] == "incomplete"
    assert result["missing"] == 2 and result["not_yet_published"] == 2


def test_no_published_reference_month_fails(tmp_path, monkeypatch, capsys):
    code, result = run_cursor_on_funding(
        tmp_path,
        monkeypatch,
        capsys,
        at("2026-12-01"),
        absent=("2026-10", "2026-11"),
        stamps={},
    )
    assert code == 1 and result["outcome"] == "failed"
    assert "2026-10" in result["error"]
