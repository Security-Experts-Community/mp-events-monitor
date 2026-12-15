import io
import logging
import threading
from unittest.mock import Mock

import pytest

from nomos import source_collect as sc
from nomos.source_progress import ProgressConsole


class Terminal(io.StringIO):
    def isatty(self):
        return True


def test_progress_resume_and_eta(monkeypatch):
    stream = Terminal()
    console = ProgressConsole(stream)
    monkeypatch.setenv("COLUMNS", "100")
    with console.live() as update:
        update(0, 4, "Группировка")
        assert "  0% 0/4" in console.line(80)
        update(1, 4, "Из кэша")
        assert "~--:--:--" in console.line(80)
        update(2, 4, "Сверено", 6)
        assert "50% 2/4" in console.line(80)
        assert "~00:00:12" in console.line(80)
        width = console.line(80).index("]")
        update(2, 4, "Группировка")
        assert console.line(80).index("]") == width
        update(2, 4, "Восстановление")
        assert console.line(80).index("]") == width
        assert len(console.line(30)) <= 30
        update(3, 4, "Сверено", 4)
        assert "~00:00:05" in console.line(80)
        update(4, 4, "Сверено", 5)
        assert console.line(80).index("]") == width
    assert "100% 4/4" in stream.getvalue()
    assert stream.getvalue().endswith("\n")


def test_wait_warning_and_interruption():
    stream = Terminal()
    console = ProgressConsole(stream)
    refreshed = threading.Event()
    real_draw = console._draw

    def draw():
        real_draw()
        if threading.current_thread() is not threading.main_thread():
            refreshed.set()

    console._draw = draw
    log = logging.Logger("test")
    log.addHandler(console)
    with pytest.raises(KeyboardInterrupt), console.live() as update:
        update(0, 12, "COUNT(*)")
        log.info("detail")
        log.warning("retry")
        assert refreshed.wait(3)
        raise KeyboardInterrupt
    log.error("stopped")
    output = stream.getvalue()
    assert "detail" not in output and "retry" in output and "100%" not in output
    assert output.count("COUNT(*)") >= 3 and output.endswith("\nstopped\n")


def test_redirected_stream_keeps_plain_log():
    stream = io.StringIO()
    console = ProgressConsole(stream)
    log = logging.Logger("test")
    log.addHandler(console)
    with console.live() as update:
        assert update is None
        log.info("[1/2] detail")
    assert stream.getvalue() == "[1/2] detail\n"


def test_retries_and_checkpoints_count_once(tmp_path, monkeypatch):
    api = Mock(side_effect=[sc.Retryable("retry"), ([], False), ([], False)])
    monkeypatch.setattr(sc, "aggregate", api)
    monkeypatch.setattr(sc.time, "sleep", lambda _: None)
    events = []

    def run():
        sc.collect(None, "demo", 0, 60, True, 60, 1, tmp_path, progress=lambda *x: events.append(x))

    run()
    assert any(e[2] == "Повтор 2/3" for e in events)
    assert all(e[0] == 0 for e in events[:-1])
    assert events[-1][:3] == (1, 1, "Сверено") and events[-1][3] is not None
    events.clear()
    run()
    assert api.call_count == 3 and events[-1] == (1, 1, "Из кэша", None)


def test_failed_window_never_completes(tmp_path, monkeypatch):
    monkeypatch.setattr(sc, "aggregate", Mock(side_effect=sc.Retryable("error")))
    monkeypatch.setattr(sc.time, "sleep", lambda _: None)
    update = Mock()
    with pytest.raises(RuntimeError, match="Интервал не подтверждён"):
        sc.collect(None, "demo", 0, 60, True, 60, 1, tmp_path, progress=update)
    assert update.called and all(call.args[0] == 0 for call in update.call_args_list)
