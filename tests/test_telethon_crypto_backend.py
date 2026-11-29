import logging

from app import telegram_client


def test_cryptg_is_available_in_ci():
    from telethon.crypto import aes

    assert aes.cryptg is not None


def test_crypto_backend_startup_log(monkeypatch, caplog):
    monkeypatch.setattr(telegram_client.aes, "cryptg", object())
    with caplog.at_level(logging.INFO, logger="forwarder"):
        telegram_client.log_telethon_crypto_backend()
    assert "backend=cryptg" in caplog.text

    caplog.clear()
    monkeypatch.setattr(telegram_client.aes, "cryptg", None)
    telegram_client.log_telethon_crypto_backend()
    assert "backend=fallback" in caplog.text
