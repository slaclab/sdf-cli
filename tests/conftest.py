from pathlib import Path

import pytest

FACILITY_IDS = str(Path(__file__).parent / 'fixtures' / 'facility-ids.yaml')


@pytest.fixture(autouse=True)
def facility_ids_env(monkeypatch):
    """k8s-job handlers load COACTD_FACILITY_IDS at startup; point it at the test file."""
    monkeypatch.setenv('COACTD_FACILITY_IDS', FACILITY_IDS)
    return FACILITY_IDS
