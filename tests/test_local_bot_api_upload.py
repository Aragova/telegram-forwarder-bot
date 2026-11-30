import asyncio
from types import SimpleNamespace

import pytest
from aiogram.types import FSInputFile

from app import local_bot_api_upload as upload


def _bot(base="http://127.0.0.1:8081/bot{token}/{method}", local=True):
    return SimpleNamespace(session=SimpleNamespace(api=SimpleNamespace(base=base, is_local=local)))


@pytest.mark.parametrize("base", [
    "http://127.0.0.1:8081/bot{token}/{method}",
    "http://telegram-bot-api:8081/bot{token}/{method}",
])
def test_shared_file_uri(tmp_path, monkeypatch, base):
    path = tmp_path / "a b.mp4"
    path.write_bytes(b"video")
    monkeypatch.setattr(upload.settings, "local_bot_api_upload_root", str(tmp_path))
    assert asyncio.run(upload.local_upload_input(_bot(base), path)) == path.as_uri()


@pytest.mark.parametrize("base,local", [
    ("https://api.telegram.org/bot{token}/{method}", True),
    ("http://127.0.0.1:8081/bot{token}/{method}", False),
    ("http://user:password@localhost:8081/bot{token}/{method}", True),
])
def test_non_shared_endpoint_stays_multipart(tmp_path, monkeypatch, base, local):
    path = tmp_path / "video.mp4"
    path.write_bytes(b"x")
    monkeypatch.setattr(upload.settings, "local_bot_api_upload_root", str(tmp_path))
    assert isinstance(asyncio.run(upload.local_upload_input(_bot(base, local), path)), FSInputFile)


def test_disabled_or_outside_or_missing_path(tmp_path, monkeypatch):
    path = tmp_path / "video.mp4"
    path.write_bytes(b"x")
    shared = tmp_path / "shared"
    shared.mkdir()
    escape = shared / "escape.mp4"
    escape.symlink_to(path)
    for root, candidate in [
        ("", path), (str(shared), path), (str(shared), escape),
        (str(shared), shared / "missing.mp4"), ("relative", path),
    ]:
        monkeypatch.setattr(upload.settings, "local_bot_api_upload_root", root)
        assert isinstance(asyncio.run(upload.local_upload_input(_bot(), candidate)), FSInputFile)


def test_oversized_file_stays_multipart(tmp_path, monkeypatch):
    path = tmp_path / "video.mp4"
    path.write_bytes(b"xxx")
    monkeypatch.setattr(upload.settings, "local_bot_api_upload_root", str(tmp_path))
    monkeypatch.setattr(upload, "MAX_LOCAL_UPLOAD_BYTES", 2)
    assert isinstance(asyncio.run(upload.local_upload_input(_bot(), path)), FSInputFile)
