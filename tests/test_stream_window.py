"""Unit test window & alert di stream consumer + notifikasi Telegram (tidak butuh docker)."""
from datetime import datetime, timedelta

from quality import WIB
from stream_consumer.consumer import WindowAggregator, window_start
from monitoring import notify

T0 = datetime(2026, 12, 12, 10, 0, 0, tzinfo=WIB)


def test_window_start_floor_to_minute():
    assert window_start(T0 + timedelta(seconds=59)) == T0
    assert window_start(T0 + timedelta(seconds=60)) == T0 + timedelta(minutes=1)


def test_window_not_closed_before_grace():
    agg = WindowAggregator(timedelta(seconds=60), timedelta(seconds=5), 35)
    agg.add("R103", T0 + timedelta(seconds=10), 36, now=T0 + timedelta(seconds=10))
    assert agg.close_ready(T0 + timedelta(seconds=64)) == []
    assert len(agg.close_ready(T0 + timedelta(seconds=65))) == 1


def test_alert_when_average_above_threshold():
    agg = WindowAggregator(timedelta(seconds=60), timedelta(seconds=5), 35)
    for i, t in enumerate([36, 38, 40]):
        agg.add("R103", T0 + timedelta(seconds=i * 2), t, now=T0)
    for i, t in enumerate([28, 29]):
        agg.add("R101", T0 + timedelta(seconds=i * 2), t, now=T0)
    out = {w["room_id"]: w for w in agg.close_ready(T0 + timedelta(minutes=2))}
    assert out["R103"]["avg"] == 38.0 and out["R103"]["alert"] is True
    assert out["R101"]["avg"] == 28.5 and out["R101"]["alert"] is False


def test_single_spike_does_not_alert_if_average_below():
    """Satu bacaan 39 °C di antara bacaan normal tidak memicu alert (pakai rata-rata window)."""
    agg = WindowAggregator(timedelta(seconds=60), timedelta(seconds=5), 35)
    for i, t in enumerate([29, 29, 39, 29]):
        agg.add("R102", T0 + timedelta(seconds=i * 2), t, now=T0)
    (w,) = agg.close_ready(T0 + timedelta(minutes=2))
    assert w["alert"] is False and w["max"] == 39


def test_late_data_counted_not_added():
    agg = WindowAggregator(timedelta(seconds=60), timedelta(seconds=5), 35)
    assert agg.add("R101", T0, 30, now=T0 + timedelta(minutes=5)) is False
    assert agg.late == 1 and agg.buf == {}


def test_telegram_noop_without_token(monkeypatch):
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)
    monkeypatch.setattr(notify.requests, "post", lambda *a, **k: (_ for _ in ()).throw(AssertionError("tidak boleh kirim")))
    assert notify.send_telegram("tes") is False


def test_telegram_sends_when_configured(monkeypatch):
    sent = {}

    class R:
        ok, status_code = True, 200

        @staticmethod
        def json():
            return {"ok": True}

    def fake_post(url, json, timeout):
        sent.update(url=url, body=json)
        return R()

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "123:ABC")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")
    monkeypatch.setattr(notify.requests, "post", fake_post)
    assert notify.send_telegram("halo") is True
    assert sent["url"].endswith("/bot123:ABC/sendMessage") and sent["body"] == {"chat_id": "42", "text": "halo"}
