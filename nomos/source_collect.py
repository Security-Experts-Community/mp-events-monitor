"""Последовательный сбор, проверка полноты и возобновление после обрыва."""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import time
from pathlib import Path

import requests

from nomos.source_diagnostics import RequestFailure, server_reason
from nomos.source_eps import LIMITS, PDQL, Inventory, clean, integer, stamp, summarize

ENDPOINT = "/api/events/v3/events/aggregation"
CONTROL = "select(time) | group(agg: COUNT(*) as CNT)"
log = logging.getLogger("NomosSources")


class Retryable(RuntimeError):
    """Интервал не подтверждён, его можно запросить заново."""


class HeavyWindow(Retryable):
    """Тяжёлую агрегацию можно повторить меньшими частями."""


def periods(start, end, minutes):
    # Обе границы API включительны с точностью до миллисекунд.
    # [a,b] U [b-1,c] = [a,b] + [b-1,c] - [b-1,b], отдельно для каждого ключа.
    for left in range(start, end, minutes * 60):
        right = min(end, left + minutes * 60)
        yield left, right


def aggregate(session, host, start, end, verify, timeout, statement, limit):
    with session.post(
        f"https://{host}{ENDPOINT}",
        params={"groupId": "-1", "limit": limit},
        json={"filter": statement, "timeFrom": start, "timeTo": end},
        timeout=(10, timeout),
        verify=verify,
        allow_redirects=False,
    ) as response:
        status = response.status_code
        if status != 200:
            reason = server_reason(response, session)
            error = f"HTTP {status}. {reason}"
            if status in {408, 504}:
                raise HeavyWindow(error)
            if status == 429 or status >= 500:
                raise Retryable(error)
            raise RequestFailure(error)
        try:
            result = response.json()
        except ValueError as exc:
            raise Retryable(
                f"HTTP 200. Некорректный JSON. {server_reason(response, session)}"
            ) from exc
        if not isinstance(result, dict):
            raise Retryable("HTTP 200. Ожидался объект JSON с результатом агрегации.")
        if result.get("errors") or result.get("error"):
            reason = server_reason(response, session, document=result)
            raise Retryable(f"HTTP 200. Ошибка агрегации. {reason}")
        if not isinstance(result.get("rows"), list):
            reason = server_reason(response, session, document=result)
            raise Retryable(f"HTTP 200. Нет массива rows. {reason}")
        if type(result.get("hasMoreResults")) is not bool:
            raise Retryable("HTTP 200. Нет признака полноты ответа SIEM (hasMoreResults).")
    return result["rows"], result["hasMoreResults"]


def verified(read, left, right):
    for limit in LIMITS:
        rows, more = read(left, right, f"{PDQL} | limit({limit})", limit)
        if not more and len(rows) < limit:
            break
        rows = []
        log.warning("Достигнут лимит %d групп. Границы интервала сохранены.", limit)
    else:
        raise HeavyWindow("Выдача обрезана даже при максимальном лимите групп.")
    # Не принимаем hasMoreResults=false за доказательство полноты.
    counts, more = read(left, right, CONTROL, 2)
    if more or len(counts) > 1:
        raise Retryable("Некорректный контрольный ответ")
    if counts and (
        not isinstance(counts[0], dict)
        or not isinstance(counts[0].get("values"), list)
        or len(counts[0]["values"]) != 1
    ):
        raise Retryable("Нет значения контрольного счётчика")
    total = integer(counts[0]["values"][0]) if counts else 0
    data = {}
    for row in rows:
        if (
            not isinstance(row, dict)
            or not isinstance(row.get("groups"), list)
            or not isinstance(row.get("values"), list)
            or len(row["values"]) != 3
        ):
            raise Retryable("Неполная строка агрегации")
        key = tuple(map(clean, row["groups"]))
        if len(key) != 7:
            raise Retryable("Неполный ключ источника")
        n, first, last = map(integer, row["values"])
        if not n or not left * 1000 <= first <= last <= right * 1000:
            raise Retryable("Неверные границы группы")
        merge(data, key, n, first, last)
    actual = sum(v[0] for v in data.values())
    if actual != total:
        raise Retryable(f"Расхождение с COUNT(*): {actual} / {total}")
    return data


def merge(target, key, n, first, last):
    if key in target:
        prev = target[key]
        prev[0] += n
        prev[1] = min(prev[1], first)
        prev[2] = max(prev[2], last)
    else:
        target[key] = [n, first, last]


def interval(read, left, right, first_window):
    step = 0 if first_window else 1
    part = verified(read, left - step, right)
    if step:
        overlap = verified(read, left - 1, left)
        for key, (n, _, _) in overlap.items():
            if key not in part or part[key][0] < n:
                raise Retryable("Состав записей на стыке изменился")
            part[key][0] -= n
            if not part[key][0]:
                del part[key]
    return part


def split_interval(read, left, right, first_window):
    """Уменьшаем стоимость запроса, сохраняя исходное окно расчёта пиков."""
    middle = left + (right - left) // 2
    merged = interval(read, left, middle, first_window)
    tail = interval(read, middle, right, False)
    for k, (n, first, last) in tail.items():
        merge(merged, k, n, first, last)
    return merged


def checkpoint(path):
    frame = path.read_bytes()
    if len(frame) < 32 or hashlib.sha256(frame[32:]).digest() != frame[:32]:
        raise ValueError("Повреждена контрольная точка")
    return json.loads(gzip.decompress(frame[32:]))


def save(path, payload):
    raw = gzip.compress(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(), compresslevel=1
    )
    temp = path.with_suffix(".tmp")
    temp.write_bytes(hashlib.sha256(raw).digest() + raw)
    temp.replace(path)


def collect(
    session, host, start, end, verify, timeout, minutes, folder, pause=0.25, *, progress=None
):
    folder = Path(folder)
    folder.mkdir(exist_ok=True, parents=True)
    if (end - start) // (minutes * 60) > 1_048_571:
        raise ValueError("Слишком много интервалов для листа Excel. Увеличьте chunk_minutes.")
    windows = list(periods(start, end, minutes))
    log.info("Для продолжения после обрыва: resume=%s", folder.resolve())
    report = Inventory()
    audit = []

    def read(lo, hi, statement, limit):
        operation = "COUNT(*)" if statement == CONTROL else f"группировка до {limit}"
        log.info("SIEM %s · %s — %s UTC", operation, stamp(lo), stamp(hi))
        if progress:
            progress(i, len(windows), "COUNT(*)" if statement == CONTROL else "Группировка")
        time.sleep(pause)
        try:
            return aggregate(session, host, lo, hi, verify, timeout, statement, limit)
        except (RequestFailure, Retryable, requests.RequestException) as exc:
            log.info("Параметры запроса · timeFrom=%d timeTo=%d · PDQL %s", lo, hi, statement)
            context = (
                f"Окно {i + 1}/{len(windows)} · {operation} · {stamp(lo)} — {stamp(hi)} UTC"
                f"\nPOST {ENDPOINT}?groupId=-1&limit={limit} · "
            )
            if isinstance(exc, (RequestFailure, Retryable)):
                raise type(exc)(context + str(exc)) from exc
            if isinstance(exc, requests.exceptions.SSLError):
                raise RequestFailure(context + "Ошибка TLS при обращении к SIEM.") from exc
            if isinstance(exc, requests.ReadTimeout):
                raise HeavyWindow(context + f"Нет ответа за {timeout} с.") from exc
            if isinstance(exc, requests.ConnectTimeout):
                raise Retryable(context + "Соединение с SIEM не установлено за 10 с.") from exc
            if isinstance(exc, (requests.Timeout, requests.ConnectionError)):
                raise Retryable(context + type(exc).__name__) from exc
            raise RequestFailure(context + type(exc).__name__) from exc

    for i, (lo, hi) in enumerate(windows):
        began = time.monotonic()
        path = folder / f"{lo}-{hi}.part"
        if progress:
            progress(i, len(windows), "Подготовка")
        log.info("[%d/%d] %s — %s UTC", i + 1, len(windows), stamp(lo), stamp(hi))
        part = None
        if path.exists():
            if progress:
                progress(i, len(windows), "Восстановление")
            try:
                payload = checkpoint(path)
                if payload["window"] == [start, lo, hi, host]:
                    part = {tuple(k): v for k, v in payload["rows"]}
                    log.info("Восстановлен подтверждённый интервал")
            except (ValueError, OSError, KeyError, TypeError, EOFError):
                log.warning("Повреждённая точка будет пересобрана")
        restored = part is not None
        if not restored:
            get_interval = interval
            for attempt in range(3):
                try:
                    part = get_interval(read, lo, hi, i == 0)
                    break
                except requests.exceptions.SSLError:
                    raise
                except (Retryable, requests.Timeout, requests.ConnectionError) as exc:
                    log.warning(
                        "Попытка %d/3. %s",
                        attempt + 1,
                        str(exc) if isinstance(exc, Retryable) else type(exc).__name__,
                    )
                    if isinstance(exc, (HeavyWindow, requests.ReadTimeout)) and hi - lo > 60:
                        get_interval = split_interval
                        log.info("Повтор по половинам интервала без изменения его границ")
                    if attempt == 2:
                        reason = str(exc) if isinstance(exc, Retryable) else type(exc).__name__
                        raise RequestFailure(
                            f"Интервал не подтверждён после трёх попыток. {reason}\n"
                            "Итоговый отчёт не создан. Используйте resume."
                        ) from exc
                    if progress:
                        progress(i, len(windows), f"Повтор {attempt + 2}/3")
                    time.sleep(5 * (attempt + 1))
            if progress:
                progress(i, len(windows), "Сохранение")
            save(path, {"window": [start, lo, hi, host], "rows": list(part.items())})
        total = sum(v[0] for v in part.values())
        audit.append((lo, hi, total))
        log.info("Сверено. Записей без повторов на границе: %d", total)
        summarize(({"groups": list(k), "values": v} for k, v in part.items()), report, lo, hi)
        if progress:
            progress(
                i + 1,
                len(windows),
                "Из кэша" if restored else "Сверено",
                None if restored else time.monotonic() - began,
            )
        del part
    return report, audit
