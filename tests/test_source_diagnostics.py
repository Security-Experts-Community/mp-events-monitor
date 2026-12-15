import json
import logging
from unittest.mock import Mock, patch

import pytest
import requests

from nomos import source_collect as sc
from nomos.source_auth import authenticate
from nomos.source_diagnostics import RequestFailure, server_reason
from nomos.source_eps import PDQL


def response(payload, status=400, content_type="application/json"):
    result = requests.Response()
    result.status_code = status
    result.headers["Content-Type"] = content_type
    result._content = (payload if isinstance(payload, str) else json.dumps(payload)).encode()
    result._content_consumed = True
    return result


FIELD = {
    "message": "BadRequest",
    "code": 400,
    "errors": [
        {
            "source": {"displayName": "private-host", "ipAddresses": ["192.0.2.1"]},
            "sensitive": True,
            "error": {
                "source": "Projection",
                "field": "event_src.example",
                "type": "Events.Filters.Validation.Pdql.FieldNotFound.Error",
                "message": "",
            },
        }
    ],
}


def test_first_window_failure(tmp_path, caplog):
    with requests.Session() as session:
        session.post = Mock(return_value=response(FIELD))
        caplog.set_level(logging.INFO, logger="NomosSources")
        with pytest.raises(RequestFailure) as exc:
            sc.collect(session, "example.org", 0, 50400, True, 60, 5, tmp_path, pause=0)
        session.post.assert_called_once()
    text = str(exc.value)
    for expected in (
        "Окно 1/168",
        "группировка",
        "00:05:00 UTC",
        "HTTP 400",
        "Projection",
        "PDQL не нашёл поле «event_src.example»",
        "FieldNotFound.Error",
        "limit=100000",
    ):
        assert expected in text
    assert "private-host" not in text and "192.0.2.1" not in text
    assert PDQL in caplog.text and "timeFrom=0 timeTo=300" in caplog.text
    assert not list(tmp_path.iterdir())


def test_control_query_failure(tmp_path):
    with requests.Session() as session:
        session.post = Mock(
            side_effect=[
                response({"rows": [], "hasMoreResults": False}, 200),
                response({"traceId": "trace-17", "errors": {"timeFrom": ["Outside retention"]}}),
            ]
        )
        with pytest.raises(RequestFailure) as exc:
            sc.collect(session, "example.org", 0, 300, True, 60, 5, tmp_path, pause=0)
    for part in ("COUNT(*)", "limit=2", "timeFrom — Outside retention", "trace-17"):
        assert part in str(exc.value)


@pytest.mark.parametrize(
    "status,expected",
    [
        (200, sc.Retryable),
        (400, RequestFailure),
        (429, sc.Retryable),
        (500, sc.Retryable),
        (504, sc.HeavyWindow),
    ],
)
def test_codes_and_details(status, expected):
    with requests.Session() as session:
        session.post = Mock(
            return_value=response(
                {"errors": [{"error": {"message": "syntax error", "position": 42, "code": 1277}}]},
                status,
            )
        )
        with pytest.raises(expected) as exc:
            sc.aggregate(session, "example.org", 0, 300, True, 60, PDQL, 100000)
    assert f"HTTP {status}" in str(exc.value)
    assert all(x in str(exc.value) for x in ("syntax error", "позиция 42", "1277"))


def test_preserve_last_error_on_retries(tmp_path, monkeypatch):
    monkeypatch.setattr(sc.time, "sleep", lambda _: None)
    with requests.Session() as session:
        session.post = Mock(
            return_value=response({"error": {"message": "backend unavailable"}}, 503)
        )
        with pytest.raises(RequestFailure, match="backend unavailable"):
            sc.collect(session, "example.org", 0, 300, True, 60, 5, tmp_path, pause=0)
        assert session.post.call_count == 3


@pytest.mark.parametrize(
    "text,kind,expected",
    [
        ("", "application/json", "пустой ответ"),
        ("<html>private</html>", "text/html", "HTML/XML"),
        ('{"message":"BadRequest"}', "application/json", "не передал"),
        ("Недопустимый лимит\nprivate", "text/plain", "Недопустимый лимит"),
        ("{broken private", "application/json", "не передал"),
    ],
)
def test_unstructured(text, kind, expected):
    r = response(text, content_type=kind)
    r.headers["X-Request-ID"] = "request-123"
    with requests.Session() as session:
        reason = server_reason(r, session)
    assert "request-123" in reason and expected in reason and "private" not in reason


def test_redaction():
    with requests.Session() as session:
        session.headers["Authorization"] = "Bearer token-for-test"
        session.cookies.set("session", "only-cookie")
        r = response(
            {
                "message": "token-for-test only-cookie\n\u001b[0m",
                "detail": "password=private",
                "traceId": "valid-id",
                "rows": [{"message": "private-row"}],
                "errors": [
                    {"error": {"message": "Cookie: hello=private; another=private"}},
                    {"error": {"message": "pat_0123456789abcdefghijk"}},
                ],
            }
        )
        text = server_reason(r, session)
    assert "valid-id" in text
    assert not any(
        x in text for x in ("private", "only-cookie", "token-for-test", "pat_", "\n", "\x1b")
    )


def test_login_is_distinct():
    with requests.Session() as session, patch.object(session, "request") as http:
        http.return_value = response(
            {
                "message": "Вход отклонён",
                "errors": [{"error": {"type": "Login.Error", "message": "demo-user demo-pass"}}],
            }
        )
        with pytest.raises(RequestFailure) as exc:
            authenticate(session, "example.org", ("", "demo-user", "demo-pass"), True, 60)
        http.assert_called_once()
    text = str(exc.value)
    assert "проверка учётной записи" in text and "Вход отклонён" in text and "3334" in text
    assert "demo-" not in text


def test_request_id_never_exposes_a_cookie():
    with requests.Session() as session:
        session.cookies.set("session", "private-cookie")
        r = response({"message": "BadRequest"})
        r.headers["X-Request-ID"] = "private-cookie"
        r.headers["X-Correlation-ID"] = "req-1234-5678"
        reason = server_reason(r, session)
        assert "private-cookie" not in reason
        assert "req-1234-5678" in reason
