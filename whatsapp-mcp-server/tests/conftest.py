import pytest


@pytest.fixture(autouse=True)
def _isolated_outbox(tmp_path, monkeypatch):
    """Keep every test away from the real bridge outbox."""
    box = tmp_path / "_outbox"
    box.mkdir()
    monkeypatch.setenv("WHATSAPP_MEDIA_ROOTS", str(box))
