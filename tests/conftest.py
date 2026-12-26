import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import main


@pytest.fixture
def client(tmp_path, monkeypatch):
    """API client backed by an empty temporary projects folder."""
    monkeypatch.setattr(main, "PROJECTS_DIR", tmp_path)
    monkeypatch.setattr(main, "_connections", {})
    with TestClient(main.app) as c:
        yield c
