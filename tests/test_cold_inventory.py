"""The deployable owner inventory must render the approved cold-only command."""
from datetime import date
import json
from pathlib import Path

from scripts.cold_deploy import docker_command, inventory, render_units


def test_versioned_inventory_is_the_complete_cold_deployment_source():
    root = Path(__file__).parents[1]
    config = inventory(json.loads((root / 'deploy/cold.json').read_text()))
    command = docker_command(config, date(2026, 6, 29), date(2026, 11, 9), True)
    assert command[command.index('--mount') + 1] == (
        'type=bind,src=/data/cold/12TB/binance-history-data-downloader/data,dst=/data')
    assert command[command.index('--entrypoint') + 1] == 'python'
    assert '--pull=never' in command and command[-1] == '--dry-run'
    assert (
        'ghcr.io/gptcompany/binance-downloader'
        '@sha256:be39a53117531c0288bae81a4ee186173970f84f56bfe26aef58b2ad9e20d9f5'
    ) in command
    assert config['image_source_sha'] == '9af4394dba989d353759d302b0c5ad65513db314'
    units = render_units(config, '/opt/binance-cold/' + config['image_source_sha'])
    assert len(units) == 4
    assert '03:30:00 UTC' in units['binance-cold.timer']
    assert '03:00:00 UTC' in units['binance-cold-drift.timer']
