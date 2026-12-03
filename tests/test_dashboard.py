"""The dashboard renders every tab against the fixture warehouse without errors."""

import pytest
from streamlit.testing.v1 import AppTest

from common.settings import REPO_ROOT

FIXTURE_DIR = REPO_ROOT / "data_fixture"

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(
        not (FIXTURE_DIR / "gold" / "warehouse.duckdb").exists(),
        reason="run `make fixture-e2e` first",
    ),
]


def test_dashboard_renders(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PIT_DATA_DIR", str(FIXTURE_DIR))
    monkeypatch.setenv("PIT_CONFIG_DIR", str(REPO_ROOT / "tests" / "fixtures" / "config"))

    app = AppTest.from_file(str(REPO_ROOT / "dashboard" / "app.py"), default_timeout=60).run()

    assert not app.exception, app.exception
    assert len(app.tabs) == 3
    assert "FIXTURE" in app.caption[0].value
    # Switching security re-runs the point-in-time queries for another company.
    app.selectbox[0].select_index(1).run()
    assert not app.exception, app.exception
