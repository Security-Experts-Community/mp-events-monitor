"""Вход Nomos Sources в SIEM по токену или через форму единого входа."""

from __future__ import annotations

import getpass
import json
import logging
import sys
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

import requests

from nomos.source_diagnostics import RequestFailure, server_reason


class _LoginForm(HTMLParser):
    def __init__(self):
        super().__init__()
        self.action = None
        self.fields = {}
        self.inside = False
        self.password_field = False

    def handle_starttag(self, tag, attrs):
        values = dict(attrs)
        if tag == "form" and self.action is None:
            self.action = values.get("action")
            self.inside = bool(self.action)
        if tag == "input" and (values.get("type") or "").lower() == "password":
            self.password_field = True
        if tag == "input" and self.inside and values.get("name"):
            self.fields[values["name"]] = values.get("value") or ""

    def handle_endtag(self, tag):
        if tag == "form":
            self.inside = False


def _prompt_password():
    prompt = "Пароль MaxPatrol: "
    if sys.platform != "win32":
        return getpass.getpass(prompt)

    # В некоторых псевдотерминалах Windows посимвольный ввод getwch()
    # теряет спецсимволы. Читаем целую строку с выключенным эхом.
    import ctypes
    import msvcrt
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.GetConsoleMode.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    kernel.SetConsoleMode.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    handle = msvcrt.get_osfhandle(sys.stdin.fileno())
    mode = wintypes.DWORD()
    if not kernel.GetConsoleMode(handle, ctypes.byref(mode)):
        raise OSError("Не удалось получить режим консоли для скрытого ввода.")
    line_input, echo_input = 0x0002, 0x0004
    try:
        if not kernel.SetConsoleMode(handle, (mode.value | line_input) & ~echo_input):
            raise OSError("Не удалось отключить отображение пароля.")
        print(prompt, end="", file=sys.stderr, flush=True)
        return sys.stdin.readline().rstrip("\r\n")
    finally:
        if not kernel.SetConsoleMode(handle, mode.value):
            raise OSError("Не удалось восстановить режим консоли.")
        print(file=sys.stderr, flush=True)


def credentials(env):
    token = (env.get("personal_token") or env.get("mc_token") or "").strip()
    if token:
        if not token.isascii() or any(c.isspace() for c in token):
            raise ValueError("Проверьте PERSONAL_TOKEN в configs/.config.env.")
        return token, "", ""
    login = (env.get("login") or "").strip()
    if not login:
        raise ValueError("В configs/.config.env укажите PERSONAL_TOKEN или LOGIN.")
    password = env.get("password")
    if not password and sys.stdin.isatty():
        password = _prompt_password()
    if not password:
        raise ValueError("Укажите PASSWORD или запустите в терминале для скрытого ввода.")
    return "", login, password


def _trusted_url(host, current, target):
    try:
        url = urljoin(current, target)
        parts = urlsplit(url)
        if (
            parts.scheme == "https"
            and parts.hostname == host.lower()
            and parts.port in (None, 443, 3334)
            and parts.username is None
            and "\\" not in parts.netloc
        ):
            return url
    except ValueError:
        pass
    raise RuntimeError("Вход остановлен. Перенаправление за пределы настроенного стенда.")


def authenticate(session, host, auth, verify, timeout):
    token, login, password = auth
    if token:
        session.headers["Authorization"] = "Bearer " + token
        return

    def request(method, url, **kwargs):
        # Проверяем каждый переход до отправки cookies и данных формы.
        for _ in range(12):
            with session.request(
                method, url, timeout=(10, timeout), verify=verify, allow_redirects=False, **kwargs
            ) as response:
                if response.is_redirect:
                    url = _trusted_url(host, url, response.headers["Location"])
                    if response.status_code in (307, 308) and "password" in kwargs.get("json", {}):
                        raise RuntimeError("Вход остановлен. Повторная отправка пароля запрещена.")
                    if response.status_code not in (307, 308):
                        method, kwargs = "GET", {}
                    continue
                if not 200 <= response.status_code < 300:
                    reason = server_reason(response, session, private=(login, password), auth=True)
                    stage = (
                        "проверка учётной записи"
                        if urlsplit(url).path == "/ui/login"
                        else "единый вход"
                    )
                    raise RequestFailure(
                        f"Вход в MaxPatrol · {stage} · {method} · порт {urlsplit(url).port or 443}"
                        f" · HTTP {response.status_code}. {reason}"
                    )
                return url, response.text
        raise RuntimeError("Слишком много перенаправлений при входе в MaxPatrol.")

    # Та же последовательность запросов, что в MPXAuthenticator для портала SIEM.
    _, result = request(
        "POST",
        f"https://{host}:3334/ui/login",
        json={
            "username": login,
            "password": password,
            "authType": int("@" in login),
            "rememberLogin": False,
        },
    )
    try:
        flags = json.loads(result)
    except ValueError:
        flags = {}
    if isinstance(flags, dict):
        if flags.get("requiredPasswordChange"):
            raise RuntimeError("MaxPatrol требует сменить пароль через интерфейс стенда.")
        if flags.get("requiredReLogin"):
            raise RuntimeError("MaxPatrol требует повторного входа. Проверьте сеанс в интерфейсе.")
    url, html = request("GET", f"https://{host}:443/account/login")
    form = _LoginForm()
    form.feed(html)
    if form.password_field or not form.action or not form.fields:
        raise RuntimeError("Нет формы единого входа. Проверьте вход или задайте PERSONAL_TOKEN.")
    landing, body = request("POST", _trusted_url(host, url, form.action), data=form.fields)
    check = _LoginForm()
    check.feed(body)
    if check.password_field or "/ui/login" in urlsplit(landing).path.lower():
        raise RuntimeError("MaxPatrol вернул страницу входа. Проверьте доступ к SIEM.")
    if not session.cookies:
        raise RuntimeError("MaxPatrol не вернул сеансовые cookies. Проверьте способ входа.")


def logout(session, host, verify):
    """Закрыть только созданный этой утилитой сеанс, сохранив результат сбора."""
    if not session.cookies:
        return
    log = logging.getLogger("NomosSources")
    url = f"https://{host}:3334/ptms/api/sso/v2/account/logout"
    method = "POST"
    try:
        for _ in range(8):
            with session.request(
                method, url, timeout=(5, 10), verify=verify, allow_redirects=False
            ) as response:
                if response.is_redirect:
                    url = _trusted_url(host, url, response.headers["Location"])
                    if response.status_code not in (307, 308):
                        method = "GET"
                    continue
                if 200 <= response.status_code < 300:
                    log.info("Запрос выхода из MaxPatrol выполнен (HTTP %d)", response.status_code)
                else:
                    log.warning("Выход из MaxPatrol не подтверждён (HTTP %d)", response.status_code)
                return
        log.warning("Выход из MaxPatrol не подтверждён. Слишком много перенаправлений.")
    except (requests.RequestException, RuntimeError, ValueError):
        log.warning("Не удалось подтвердить выход из MaxPatrol. Локальные cookies удалены.")
    finally:
        session.cookies.clear()
