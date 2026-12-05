"""User delivery keeps the owner contract and excludes system authority."""

from pathlib import Path

from scripts.cold_deploy import render_units
from scripts.cold_host import LEGACY, drift, install, manager_state

CONFIG = {
    "image": "ghcr.io/gptcompany/binance-downloader@sha256:" + "b" * 64,
    "image_source_sha": "c" * 40,
    "user": "sam",
    "uid": 1000,
    "gid": 1000,
    "cold_root": "/data/cold/binance",
}


def test_user_units_use_owner_schedule_snapshot_and_shared_lock():
    release = Path("/opt/binance-cold") / ("a" * 40)
    system = render_units(CONFIG, release)
    user = render_units(CONFIG, release, user=True)
    for name, text in user.items():
        if name.endswith(".timer"):
            assert text == system[name]
        else:
            assert "User=" not in text
            assert "Requires=docker.service" not in text
            assert "RequiresMountsFor=" not in text
            assert "--user" in text
            assert "git" in text and "show" in text and "a" * 40 in text
            assert "ExecStart=/usr/bin/flock --nonblock %t/binance-cold.lock " in text


def test_manager_query_selects_user_bus(monkeypatch):
    calls = []

    def run(command, **kwargs):
        calls.append(command)
        return type(
            "Result",
            (),
            {
                "stdout": "FragmentPath=/tmp/unit\nDropInPaths=\nNeedDaemonReload=no\nActiveState=inactive\nUnitFileState=disabled"
            },
        )()

    monkeypatch.setattr("scripts.cold_host.subprocess.run", run)
    manager_state("binance-cold.service", user=True)
    assert calls[0][:3] == ["/usr/bin/systemctl", "--user", "show"]


def test_user_drift_requires_all_system_authorities_masked(tmp_path):
    release = tmp_path / ("a" * 40)
    release.mkdir()
    approved = tmp_path / "approved"
    approved.mkdir()
    units = tmp_path / "units"
    install(CONFIG, release, units, user=True)
    queried = []

    def query(name):
        return {
            "FragmentPath": "/dev/null" if name in LEGACY else str(units / name),
            "DropInPaths": "",
            "NeedDaemonReload": "no",
            "ActiveState": "inactive",
            "UnitFileState": "masked" if name in LEGACY else "disabled",
        }

    def system_query(name):
        queried.append(name)
        return {
            "FragmentPath": "/dev/null",
            "DropInPaths": "",
            "NeedDaemonReload": "no",
            "ActiveState": "inactive",
            "UnitFileState": "masked",
        }

    assert (
        drift(
            CONFIG,
            release,
            approved,
            units,
            query=query,
            user=True,
            system_query=system_query,
        )
        == []
    )
    assert set(queried) == set(LEGACY) | set(render_units(CONFIG, release))

    def unmasked(name):
        state = system_query(name)
        state["UnitFileState"] = "enabled"
        return state

    findings = drift(
        CONFIG, release, approved, units, query=query, user=True, system_query=unmasked
    )
    assert len(findings) == len(queried) // 2
    assert all(item.startswith("system authority:") for item in findings)


def test_user_download_requires_explicit_cold_mount_before_start():
    release = Path("/opt/binance-cold") / ("a" * 40)
    units = render_units(CONFIG, release, user=True)
    service = units["binance-cold.service"]
    header = service.split("[Service]", 1)[0]
    assert f"AssertPathIsMountPoint={CONFIG['cold_root']}\n" in header
    assert "ConditionPathIsMountPoint=" not in service
    assert "AssertPathIsMountPoint=" not in units["binance-cold-drift.service"]
