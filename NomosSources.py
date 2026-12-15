"""Автономная диагностика источников MaxPatrol SIEM по хранилищу."""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import requests
from dotenv import dotenv_values
from urllib3.exceptions import InsecureRequestWarning

from nomos.source_auth import authenticate, credentials, logout
from nomos.source_collect import checkpoint, collect, save
from nomos.source_diagnostics import RequestFailure
from nomos.source_eps import stamp
from nomos.source_progress import ProgressConsole
from nomos.source_report import save_report


def options(argv, env):
    parser = argparse.ArgumentParser(
        description="Сохранённые события и средний EPS по источникам MaxPatrol SIEM."
    )
    parser.add_argument(
        "--time_delta_hours",
        "-d",
        type=int,
        default=env.get("time_delta_hours", "1"),
        help="глубина в целых часах (по умолчанию 1)",
    )
    parser.add_argument(
        "--lag_minutes",
        type=int,
        default=env.get("lag_minutes", "10"),
        help="отступ от текущего времени для доставки событий в минутах (по умолчанию 10)",
    )
    parser.add_argument(
        "--end",
        help="конец периода в ISO 8601 с часовым поясом, например 2026-01-15T12:00:00+03:00",
    )
    parser.add_argument(
        "--out_folder", default=env.get("sources_out_folder") or "out_sources", help="папка отчётов"
    )
    parser.add_argument(
        "--verify_tls",
        choices=("true", "false"),
        default=env.get("sources_verify_tls", "true").lower(),
        help="проверка сертификата SIEM, по умолчанию true",
    )
    parser.add_argument(
        "--siem_request_timeout",
        type=int,
        default=env.get("siem_request_timeout", "600"),
        help="тайм-аут чтения в секундах",
    )
    parser.add_argument(
        "--chunk_minutes",
        type=int,
        default=env.get("chunk_minutes", "5"),
        help="размер окна в минутах, по умолчанию 5",
    )
    parser.add_argument("--resume", type=Path, help="продолжить прерванный сбор из папки .partial")
    args = parser.parse_args(["--" + s if "=" in s and not s.startswith("-") else s for s in argv])
    if args.lag_minutes < 0:
        parser.error("lag_minutes не может быть отрицательным")
    if args.chunk_minutes <= 0 or 60 % args.chunk_minutes:
        parser.error("chunk_minutes должен быть положительным делителем 60")
    if args.time_delta_hours < 1 or args.siem_request_timeout < 1:
        parser.error("Глубина и тайм-аут должны быть положительными.")
    if args.verify_tls not in ("true", "false"):
        parser.error("sources_verify_tls должен быть true или false")
    return args


def run(argv):
    config = Path("configs/.config.env")
    if not config.exists():
        config.parent.mkdir(exist_ok=True)
        example = config.with_name("example.sources.env")
        if not example.exists():
            example.write_text(
                "HOST=siem.example.org\nPERSONAL_TOKEN=\n"
                "# LOGIN=user@example.org\n# PASSWORD=\n# time_delta_hours=1\n",
                encoding="utf-8",
            )
    env = {
        str(k).lower(): v
        for k, v in dotenv_values(config, encoding="utf-8-sig", interpolate=False).items()
        if v
    }
    env.update({k.lower(): v for k, v in os.environ.items() if v})
    if any(
        arg.lstrip("-").split("=")[0].lower() in {"password", "personal_token", "mc_token"}
        for arg in argv
    ):
        raise ValueError("Секреты нельзя передавать через аргументы запуска.")
    args = options(argv, env)
    host = (env.get("mpx_host") or env.get("host") or "").strip()
    if not re.fullmatch(r"[a-zA-Z0-9._-]+", host):
        raise ValueError("Укажите HOST без https:// и порта в configs/.config.env.")
    auth = credentials(env)
    now = int(time.time())
    end = now - args.lag_minutes * 60
    if args.resume:
        if args.end:
            raise ValueError("Для resume время уже зафиксировано.")
        saved = checkpoint(args.resume / "run.info")
        if (
            not isinstance(saved, dict)
            or saved.get("host") != host
            or saved.get("version") != 1
            or not all(
                type(saved.get(k)) is int and saved[k] > 0 for k in ("hours", "minutes", "end")
            )
            or 60 % saved["minutes"]
            or saved["end"] > now
        ):
            raise ValueError("Контрольная точка другого стенда или версии.")
        args.time_delta_hours = saved["hours"]
        args.chunk_minutes = saved["minutes"]
        end = saved["end"]
    if args.end:
        dt = datetime.fromisoformat(args.end.replace("Z", "+00:00"))
        if dt.tzinfo is None or dt.timestamp() > now:
            raise ValueError("Укажите конец периода с часовым поясом, не позднее текущего момента.")
        end = int(dt.timestamp())
    start = end - args.time_delta_hours * 3600
    if start < 0:
        raise ValueError("Слишком большая глубина для выбранной даты.")
    folder = Path(args.out_folder)
    folder.mkdir(exist_ok=True, parents=True)
    name = (
        "NomosSources_"
        + stamp(end).replace("-", "").replace(" ", "_").replace(":", "")
        + f"Z_{args.time_delta_hours}h_"
        + uuid4().hex[:8]
    )
    dest = folder / (name + ".xlsx")
    partial = args.resume or folder / (name + ".partial")
    if not args.resume:
        partial.mkdir()
        save(
            partial / "run.info",
            dict(
                version=1,
                host=host,
                hours=args.time_delta_hours,
                minutes=args.chunk_minutes,
                end=end,
            ),
        )
    log = logging.getLogger("NomosSources")
    console = ProgressConsole()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            console,
            logging.FileHandler(folder / (name + ".log"), encoding="utf-8"),
        ],
    )
    log.info("Период: %s — %s UTC, глубина %d ч", stamp(start), stamp(end), args.time_delta_hours)
    verify = args.verify_tls == "true"
    if not verify:
        log.warning("Проверка TLS отключена для этого запуска.")
        requests.packages.urllib3.disable_warnings(InsecureRequestWarning)
    with requests.Session() as session:
        try:
            session.trust_env = False
            if not auth[0]:
                log.info("Вход в MaxPatrol по логину и паролю")
            authenticate(session, host, auth, verify, args.siem_request_timeout)
            with console.live() as progress:
                data, audit = collect(
                    session,
                    host,
                    start,
                    end,
                    verify,
                    args.siem_request_timeout,
                    args.chunk_minutes,
                    partial,
                    progress=progress,
                )
            log.info(
                "Устройств: %d, источников: %d, записей: %d",
                len(data.nodes),
                len(data.sources),
                data.total,
            )
            if not data.total:
                log.warning(
                    "В указанном интервале нет доступных записей. Проверьте права и срок хранения."
                )
            log.info("Формирую книгу Excel")
            save_report(dest, data, host, start, end, audit)
        except (Exception, KeyboardInterrupt) as exc:
            if isinstance(exc, RequestFailure):
                log.error("%s\nЖурнал: %s", exc, (folder / (name + ".log")).resolve())
            if not auth[0]:
                logout(session, host, verify)
            raise
    if not args.resume:
        try:
            for lo, hi, _ in audit:
                (partial / f"{lo}-{hi}.part").unlink()
            (partial / "run.info").unlink()
            partial.rmdir()
        except OSError:
            log.warning("Остались дополнительные файлы в %s", partial)
    log.info("Готово. %s", dest.resolve())


def main():
    if getattr(sys, "frozen", False):
        os.chdir(Path(sys.executable).parent)
    try:
        run(sys.argv[1:])
    except KeyboardInterrupt:
        logging.warning("Сбор прерван. Путь для resume указан в журнале.")
        return 130
    except RequestFailure:
        # Уже показали причину до запроса выхода.
        return 1
    except requests.exceptions.SSLError:
        logging.error("Проверка TLS не пройдена. Проверьте сертификат сервера и цепочку доверия.")
    except requests.RequestException as exc:
        logging.error("Сбой обращения к SIEM (%s). Отчёт не сформирован.", type(exc).__name__)
    except (ValueError, RuntimeError, OSError, EOFError) as exc:
        logging.error("%s", exc)
    else:
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
