import os
import stat

import pytest

import outbox
import whatsapp


@pytest.fixture
def box(tmp_path, monkeypatch):
    d = tmp_path / "outbox"
    d.mkdir()
    monkeypatch.setenv("WHATSAPP_MEDIA_ROOTS", str(d))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    return d


def test_outbox_dir_default(tmp_path, monkeypatch):
    monkeypatch.delenv("WHATSAPP_MEDIA_ROOTS", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    assert outbox.outbox_dir() == tmp_path / ".local/share/whatsapp-mcp/outbox"


def test_outbox_dir_first_entry_and_absolute(tmp_path, monkeypatch):
    monkeypatch.setenv("WHATSAPP_MEDIA_ROOTS", f"{tmp_path}/a:{tmp_path}/b")
    assert outbox.outbox_dir() == tmp_path / "a"
    monkeypatch.setenv("WHATSAPP_MEDIA_ROOTS", "relative/dir")
    with pytest.raises(ValueError):
        outbox.outbox_dir()


def test_stage_copies_outside_file(box, tmp_path):
    src = tmp_path / "Report (final).pdf"
    src.write_bytes(b"%PDF-1.4 data")
    out = outbox.stage(str(src))
    assert os.path.realpath(out).startswith(os.path.realpath(box) + os.sep)
    parent = os.path.dirname(out)
    assert len(os.path.basename(parent)) == 32
    assert os.path.basename(out) == "Report (final).pdf"
    assert open(out, "rb").read() == b"%PDF-1.4 data"
    assert stat.S_IMODE(os.stat(out).st_mode) == 0o600
    assert stat.S_IMODE(os.stat(parent).st_mode) == 0o700
    assert src.exists()


def test_stage_file_already_in_outbox_unchanged(box):
    f = box / "mine.txt"
    f.write_text("x")
    assert outbox.stage(str(f)) == os.path.realpath(f)
    assert list(box.iterdir()) == [f]


def test_missing_file(box, tmp_path):
    with pytest.raises(ValueError):
        outbox.stage(str(tmp_path / "nope.txt"))


def test_directory_refused(box, tmp_path):
    with pytest.raises(ValueError):
        outbox.stage(str(tmp_path))


@pytest.mark.parametrize("name", [".env", "id_rsa", "x.db", "x.sqlite", "x.sqlite3", "a.db-wal"])
def test_secret_and_db_names_refused(box, tmp_path, name):
    f = tmp_path / name
    f.write_text("secret")
    with pytest.raises(ValueError):
        outbox.stage(str(f))
    assert list(box.iterdir()) == []


def test_symlink_to_secret_refused(box, tmp_path):
    secret = tmp_path / "id_rsa"
    secret.write_text("secret")
    link = box / "innocent.txt"
    link.symlink_to(secret)
    with pytest.raises(ValueError):
        outbox.stage(str(link))
    link2 = tmp_path / "harmless.txt"
    link2.symlink_to(secret)
    with pytest.raises(ValueError):
        outbox.stage(str(link2))


def test_oversize_refused(box, tmp_path, monkeypatch):
    f = tmp_path / "big.bin"
    f.write_bytes(b"12345")
    monkeypatch.setattr(outbox, "MAX_STAGE_BYTES", 4)
    with pytest.raises(ValueError):
        outbox.stage(str(f))


def test_sanitize_name(box, tmp_path):
    f = tmp_path / "a:b*c?.txt"
    f.write_text("x")
    assert os.path.basename(outbox.stage(str(f))) == "a_b_c_.txt"


def test_cleanup_removes_uuid_dir(box, tmp_path):
    f = tmp_path / "a.txt"
    f.write_text("x")
    staged = outbox.stage(str(f))
    outbox.cleanup(staged)
    assert list(box.iterdir()) == []


def test_cleanup_refuses_outside_outbox(box, tmp_path):
    d = tmp_path / ("a" * 32)
    d.mkdir()
    f = d / "keep.txt"
    f.write_text("x")
    outbox.cleanup(str(f))
    assert f.exists()


def test_cleanup_refuses_non_staged_in_outbox(box):
    f = box / "plain.txt"
    f.write_text("x")
    outbox.cleanup(str(f))
    assert f.exists()


class _Resp:
    status_code = 200
    text = "OK"

    def json(self):
        return {"success": True, "message": "sent"}


def test_send_file_stages_and_cleans_up(box, tmp_path, monkeypatch):
    src = tmp_path / "doc.pdf"
    src.write_bytes(b"pdf")
    seen = {}

    def fake_post(url, json, headers=None):
        p = json["media_path"]
        seen["path"] = p
        seen["existed"] = os.path.isfile(p)
        seen["bytes"] = open(p, "rb").read()
        return _Resp()

    monkeypatch.setattr(whatsapp.requests, "post", fake_post)
    ok, _ = whatsapp.send_file("1@s.whatsapp.net", str(src))
    assert ok is True
    assert seen["path"].startswith(os.path.realpath(box) + os.sep)
    assert seen["existed"] and seen["bytes"] == b"pdf"
    assert not os.path.exists(seen["path"])
    assert list(box.iterdir()) == []
    assert src.exists()


def test_send_file_refusal_returns_false(box, tmp_path, monkeypatch):
    f = tmp_path / ".env"
    f.write_text("K=V")
    monkeypatch.setattr(whatsapp.requests, "post", lambda *a, **k: pytest.fail("must not post"))
    ok, msg = whatsapp.send_file("1@s.whatsapp.net", str(f))
    assert ok is False and "refusing" in msg


def test_send_file_in_outbox_not_deleted(box, monkeypatch):
    f = box / "keep.txt"
    f.write_text("x")
    monkeypatch.setattr(whatsapp.requests, "post", lambda *a, **k: _Resp())
    ok, _ = whatsapp.send_file("1@s.whatsapp.net", str(f))
    assert ok is True
    assert f.exists()
