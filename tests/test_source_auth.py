import sys
from unittest.mock import Mock, patch

import pytest
import requests

from nomos.source_auth import authenticate, credentials


def response(status=200, text="", location=None):
    item = requests.Response()
    item.status_code = status
    item._content = text.encode()
    item._content_consumed = True
    if location:
        item.headers["Location"] = location
    return item


def test_token_has_priority_and_does_not_send_password():
    auth = credentials({"personal_token": "demo", "login": "ignored", "password": "ignored"})
    with requests.Session() as session, patch.object(session, "request") as http:
        authenticate(session, "example.org", auth, True, 12)
        assert session.headers["Authorization"] == "Bearer demo"
        http.assert_not_called()


@pytest.mark.skipif(sys.platform != "win32", reason="Windows console")
@pytest.mark.parametrize("interrupt", [False, True])
def test_windows_password_line_and_restore(monkeypatch, capsys, interrupt):
    from unittest.mock import call

    from nomos.source_auth import _prompt_password

    stream = Mock()
    stream.readline.side_effect = KeyboardInterrupt if interrupt else None
    stream.readline.return_value = " 321@TestCase!_#%$^&*()-+= я \r\n"
    monkeypatch.setattr("sys.stdin", stream)
    with patch("ctypes.WinDLL") as dll, patch("msvcrt.get_osfhandle", return_value=77):
        kernel = dll.return_value

        def get_mode(handle, mode):
            mode._obj.value = 503
            return True

        kernel.GetConsoleMode.side_effect = get_mode
        if interrupt:
            with pytest.raises(KeyboardInterrupt):
                _prompt_password()
        else:
            assert _prompt_password() == " 321@TestCase!_#%$^&*()-+= я "
        assert kernel.SetConsoleMode.call_args_list == [call(77, 499), call(77, 503)]
        assert "TestCase" not in capsys.readouterr().err


@pytest.mark.skipif(sys.platform != "win32", reason="Windows console")
def test_windows_refuses_visible_password(monkeypatch):
    from nomos.source_auth import _prompt_password

    stream = Mock()
    monkeypatch.setattr("sys.stdin", stream)
    with patch("ctypes.WinDLL") as dll, patch("msvcrt.get_osfhandle", return_value=77):
        dll.return_value.SetConsoleMode.side_effect = [False, True]
        with pytest.raises(OSError, match="отключить"):
            _prompt_password()
        stream.readline.assert_not_called()


def test_hidden_prompt_only_in_terminal(monkeypatch):
    monkeypatch.setattr("sys.stdin", Mock(isatty=lambda: True))
    with patch("nomos.source_auth._prompt_password", return_value=" x y ") as prompt:
        assert credentials({"login": "user"}) == ("", "user", " x y ")
        prompt.assert_called_once()
    monkeypatch.setattr("sys.stdin", Mock(isatty=lambda: False))
    with pytest.raises(ValueError, match="PASSWORD"):
        credentials({"login": "user"})
    with pytest.raises(ValueError, match="LOGIN"):
        credentials({})


@pytest.mark.parametrize(("login", "kind"), [("user", 0), ("user@example.org", 1)])
def test_authorized_session_and_login_form(login, kind):
    form = (
        '<form action="https://siem.example.org/signin-oidc">'
        '<input type="hidden" value="a&amp;b" name="state">'
        '<input name="code" value="demo"></form>'
    )
    replies = [
        response(),
        response(302, location="https://siem.example.org:3334/authorize"),
        response(text=form),
        response(302, location="/home"),
        response(),
    ]
    with (
        requests.Session() as session,
        patch.object(session, "request", side_effect=replies) as http,
    ):
        session.cookies.set("session", "test", domain="siem.example.org")
        auth = credentials({"login": login, "password": "demo password"})
        authenticate(session, "siem.example.org", auth, True, 15)
        first, portal, redirect, submit, landing = http.call_args_list
        assert first.args == ("POST", "https://siem.example.org:3334/ui/login")
        assert first.kwargs["json"] == {
            "username": login,
            "password": "demo password",
            "authType": kind,
            "rememberLogin": False,
        }
        assert portal.args == ("GET", "https://siem.example.org:443/account/login")
        assert redirect.args[0] == landing.args[0] == "GET"
        assert submit.kwargs["data"] == {"state": "a&b", "code": "demo"}
        assert "Authorization" not in session.headers
        for call in http.call_args_list:
            assert call.kwargs["verify"] and not call.kwargs["allow_redirects"]
            assert call.kwargs["timeout"] == (10, 15)
        assert "demo password" not in str(http.call_args_list[1:])


@pytest.mark.parametrize(
    "target",
    [
        "https://other.example.org/login",
        "http://siem.example.org/",
        "https://siem.example.org:8091/",
        "//other.example.org",
        "https://user@siem.example.org/",
    ],
)
def test_untrusted_login_redirect_stops(target):
    with requests.Session() as session, patch.object(session, "request") as http:
        http.return_value = response(302, location=target)
        with pytest.raises(RuntimeError, match="Перенаправление"):
            authenticate(session, "siem.example.org", ("", "user", "demo"), True, 15)
        assert http.call_count == 1


def test_no_password_retry_or_response_body_in_errors():
    for item in (response(401, "private"), response(307, location="/another")):
        with (
            requests.Session() as session,
            patch.object(session, "request", return_value=item) as http,
        ):
            with pytest.raises(RuntimeError) as exc:
                authenticate(session, "siem.example.org", ("", "user", "private"), True, 15)
            assert "private" not in str(exc.value) and http.call_count == 1


@pytest.mark.parametrize("failure", [False, True])
def test_logout_clears_session_even_on_error(failure):
    from nomos.source_auth import logout

    with requests.Session() as session, patch.object(session, "request") as http:
        session.cookies.set("session", "demo")
        http.side_effect = requests.Timeout() if failure else [response(204)]
        logout(session, "example.org", True)
        assert not session.cookies
        assert http.call_args.args == (
            "POST",
            "https://example.org:3334/ptms/api/sso/v2/account/logout",
        )
        assert http.call_args.kwargs["verify"]
        logout(session, "example.org", True)
        assert http.call_count == 1


@pytest.mark.parametrize("failure", [None, RuntimeError, KeyboardInterrupt, OSError])
@pytest.mark.parametrize("token", [True, False])
def test_exit_policy(tmp_path, monkeypatch, token, failure):
    import NomosSources as cli
    from nomos.source_eps import Inventory

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MPX_HOST", "siem.example.org")
    monkeypatch.setattr(
        cli, "credentials", lambda _: ("test", "", "") if token else ("", "user", "demo")
    )
    monkeypatch.setattr(cli, "authenticate", Mock())
    send_logout = Mock()
    monkeypatch.setattr(cli, "logout", send_logout)
    monkeypatch.setattr(
        cli,
        "collect",
        Mock(return_value=(Inventory(), []), side_effect=None if failure is OSError else failure),
    )
    monkeypatch.setattr(
        cli, "save_report", Mock(side_effect=OSError if failure is OSError else None)
    )
    if failure:
        with pytest.raises(failure):
            cli.run([])
    else:
        cli.run([])
    assert send_logout.call_count == int(not token and failure is not None)


@pytest.mark.parametrize("flag", ["requiredPasswordChange", "requiredReLogin"])
def test_login_requires_user_action(flag):
    import json

    with requests.Session() as session, patch.object(session, "request") as http:
        http.return_value = response(text=json.dumps({flag: True}))
        with pytest.raises(RuntimeError, match="требует"):
            authenticate(session, "example.org", ("", "user", "demo"), True, 15)
        assert http.call_count == 1
