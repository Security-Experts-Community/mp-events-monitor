"""Безопасная диагностика ответов MaxPatrol без дампа HTTP и событий."""

from __future__ import annotations

import re
from itertools import islice

from nomos.redact import MASK, redact


class RequestFailure(RuntimeError):
    """Диагностика, которую нужно показать до завершения пользовательского сеанса."""


def _safe(value, secrets):
    if not isinstance(value, (str, int)) or isinstance(value, bool):
        return ""
    text = str(value)
    for secret in secrets:
        if secret:
            text = text.replace(secret, MASK)
    # Не выводим отражённые заголовки, формы входа и значения полей авторизации.
    if re.search(
        r"(?i)(?:authorization|(?:set-)?cookie|password|passwd|secret|token|x-api-key)"
        r"""["']?\s*[:=]|<html|<!doctype|<form|<input|https?://\S+[@?]""",
        text,
    ):
        return ""
    text = redact(" ".join(text.split()))
    text = "".join(c for c in text if c.isprintable())
    return text if len(text) <= 360 else text[:357] + "..."


def _explain(value, clean, depth=0, sensitive=False):
    if depth > 4:
        return
    if isinstance(value, list):
        for item in value[:5]:
            yield from _explain(item, clean, depth + 1, sensitive)
        return
    if not isinstance(value, dict):
        if not sensitive:
            yield clean(value)
        return
    sensitive = sensitive or bool(value.get("sensitive"))
    for name in ("error", "errors", "details", "innerError"):
        sub = value.get(name)
        if not sub:
            continue
        if (
            name == "errors"
            and isinstance(sub, dict)
            and not any(key in sub for key in ("error", "type", "code", "message"))
        ):
            # ValidationProblemDetails: errors = {"timeFrom": ["..."]}.
            for field, errors in islice(sub.items(), 5):
                if not re.fullmatch(r"[\w.$\[\]-]{1,80}", field):
                    continue
                if re.search("password|cookie|secret|token|authorization", field, re.I):
                    continue
                for reason in _explain(errors, clean, depth + 1, sensitive):
                    if reason:
                        yield f"{clean(field)} — {reason}"
        else:
            yield from _explain(sub, clean, depth + 1, sensitive)
    kind = clean(value.get("type") or value.get("errorCode") or value.get("code"))
    field = clean(value.get("field") or value.get("fieldName") or value.get("parameter"))
    if kind.lower().endswith("fieldnotfound.error"):
        yield f"PDQL не нашёл поле «{field}»" if field else "PDQL не нашёл поле"
    elif field:
        yield f"поле {field}"
    if kind and not kind.startswith("http"):
        if not kind.isdigit():
            yield kind
        elif depth or kind not in {"400", "401", "403", "404", "429", "500", "502", "503", "504"}:
            yield f"код {kind}"
    for key, label in (
        ("source", "этап"),
        ("line", "строка"),
        ("column", "столбец"),
        ("position", "позиция"),
        ("offset", "смещение"),
        ("limit", "лимит"),
        ("maxLimit", "максимум"),
    ):
        detail = clean(value.get(key))
        if detail:
            yield f"{label} {detail}"
    if not sensitive:
        for name in (
            "localizedMessage",
            "userMessage",
            "message",
            "errorMessage",
            "error_description",
            "description",
            "detail",
            "title",
            "reason",
        ):
            message = clean(value.get(name))
            if message and message.lower() not in ("badrequest", "bad request", "error"):
                yield message


def server_reason(response, session, *, document=None, private=(), auth=False):
    """Только поля диагностики. Не обходим строки результата, HTTP-заголовки и стек."""
    bearer = session.headers.get("Authorization", "").removeprefix("Bearer ")
    secrets = [*private, bearer, *(cookie.value for cookie in session.cookies)]

    def clean(value):
        return _safe(value, secrets)

    reasons = []
    if document is None and len(response.content) > 131072:
        reasons.append("Ответ об ошибке больше 128 КиБ, содержимое не выводится")
    elif document is None:
        try:
            document = response.json()
        except (ValueError, RecursionError):
            if not response.content.strip():
                reasons.append("Сервер вернул пустой ответ")
            elif response.content.lstrip().startswith(b"<"):
                reasons.append("Сервер вернул HTML/XML вместо JSON")
            elif not auth and response.headers.get("Content-Type", "").lower().startswith(
                "text/plain"
            ):
                line = response.content.decode("utf-8", errors="replace").strip()
                if line and not line.startswith(("{", "[")):
                    reasons.append(clean(line.splitlines()[0]))
    if document is not None:
        for part in _explain(document, clean):
            if part and part not in reasons:
                reasons.append(part)
            if len(reasons) == 10:
                break
    reason = " · ".join(filter(None, reasons))
    if not reason:
        reason = "Сервер не передал доступного описания причины"
    identifiers = []
    for key in ("X-Request-ID", "X-Correlation-ID", "Traceparent"):
        if response.headers.get(key):
            identifiers.append(clean(response.headers[key]))
    if isinstance(document, dict):
        identifiers.extend(
            clean(document.get(k)) for k in ("traceId", "requestId", "correlationId")
        )
    ids = list(dict.fromkeys(i for i in identifiers if re.fullmatch(r"[\w.:-]{1,128}", i)))
    return reason[:1200] + (" · ID запроса " + ", ".join(ids) if ids else "")
