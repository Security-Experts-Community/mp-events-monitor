"""Одна обновляемая строка в терминале. Файл журнала получает все сообщения."""

from __future__ import annotations

import logging
import shutil
import threading
import time
from contextlib import contextmanager


def duration(seconds):
    minutes, seconds = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours:02}:{minutes:02}:{seconds:02}"


class ProgressConsole(logging.StreamHandler):
    def __init__(self, stream=None):
        super().__init__(stream)
        self.interactive = self.stream.isatty()
        self.total = self.done = self.samples = self.width = 0
        self.spent = 0.0
        self.stage = ""
        self.started = time.monotonic()

    def line(self, columns):
        percent = self.done * 100 // self.total
        elapsed = duration(time.monotonic() - self.started)
        remaining = self.total - self.done
        eta = duration(self.spent * remaining / self.samples) if self.samples else "--:--:--"
        # Резервируем место под самый длинный этап и все разряды счётчика.
        digits = len(str(self.total))
        count = f"{self.done}/{self.total}"
        suffix = f" {percent:3}% {count:<{digits * 2 + 1}} | {self.stage:<14}"
        if columns >= 72:
            suffix += f" | прошло {elapsed}"
        if remaining:
            suffix += f" | ещё ~{eta}"
        reserved = 2 + len(suffix) + (0 if remaining else len(" | ещё ~00:00:00"))
        size = min(28, max(4, columns - reserved))
        filled = size * self.done // self.total
        return ("[" + "#" * filled + "-" * (size - filled) + "]" + suffix)[:columns]

    def _draw(self):
        if not self.total:
            return
        columns = max(1, shutil.get_terminal_size().columns - 1)
        text = self.line(columns)
        self.stream.write("\r" + text.ljust(min(columns, self.width)))
        self.width = len(text)
        self.flush()

    def update(self, done, total, stage, sample=None):
        # Оценка учитывает только новые окна, включая повторы запросов.
        with self.lock:
            self.done, self.total, self.stage = done, total, stage
            if sample is not None:
                self.samples += 1
                self.spent += sample
            self._draw()

    def emit(self, record):
        # StreamHandler.handle и отрисовка используют одну блокировку.
        if self.total:
            if record.levelno < logging.WARNING:
                return
            self.stream.write("\r" + " " * self.width + "\r")
        super().emit(record)
        self._draw()

    @contextmanager
    def live(self):
        if not self.interactive:
            yield None
            return
        stop = threading.Event()

        def refresh():
            while not stop.wait(1):
                with self.lock:
                    self._draw()

        self.started = time.monotonic()
        worker = threading.Thread(target=refresh, daemon=True)
        worker.start()
        try:
            yield self.update
        finally:
            stop.set()
            worker.join()
            with self.lock:
                if self.total:
                    self.stream.write("\n")
                    self.flush()
                    self.total = 0
