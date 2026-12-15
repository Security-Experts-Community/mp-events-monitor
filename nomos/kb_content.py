"""Подготовка контента перед созданием EventPolicies."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
from pathlib import Path
from uuid import uuid4

from nomos.kb_archive import read_catalog
from nomos.kb_links import generate

log = logging.getLogger(__name__)
CACHE = Path("kb_content")
FORMAT = b"nomos-cli-1"
FILES = {
    "catalog.json",
    "policy_queries.json",
    "event_policies.json",
    "subrules.json",
    "table_mapping.json",
    "packages_names.json",
    "table_filters.json",
}


def _digest(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def export(settings, auth, target):
    base = f"https://{settings.mpx_host}:8091/api-studio"
    options = dict(cookies=auth.cookies, allow_redirects=False, verify=settings.kb_verify_tls)
    with auth.session.get(
        f"{base}/databases/content-databases", headers=auth.headers, timeout=(10, 120), **options
    ) as response:
        if response.status_code != 200:
            raise RuntimeError(f"Список баз контента: HTTP {response.status_code}")
        databases = [d["Name"] for d in response.json() if d.get("IsDeployable")]
    if not databases:
        raise RuntimeError("На стенде нет доступной базы для развёртывания")
    headers = {**auth.headers, "Content-Database": databases[-1]}
    selection = {
        "mode": "selection",
        "format": "kb",
        "selectedObjects": {"selectionMode": "Excluded", "ids": []},
        "filter": {
            "folderId": None,
            "recursive": True,
            "filters": None,
            "search": "",
            "sort": [{"name": "objectId", "order": 0, "type": 0}],
            "setId": "00000000-0000-0000-0000-000000000001",
            "withoutSets": False,
        },
    }
    log.info("Выгрузка БЗ со стенда %s, ожидание данных до 1800 с", settings.mpx_host)
    with auth.session.post(
        f"{base}/siem/export",
        headers=headers,
        json=selection,
        stream=True,
        timeout=(10, 1800),
        **options,
    ) as response:
        if response.status_code not in (200, 201):
            raise RuntimeError(f"Экспорт БЗ: HTTP {response.status_code}. Проверьте права.")
        with target.open("wb") as handle:
            for number, chunk in enumerate(response.iter_content(1024 * 1024), 1):
                handle.write(chunk)
                if handle.tell() > 2 * 1024**3:
                    raise ValueError("Размер выгрузки превысил 2 ГиБ")
                if number % 16 == 0:
                    log.info("Получено %d МиБ", handle.tell() // 1024**2)


def _cached(root):
    try:
        version = (root / "current").read_text(encoding="ascii").strip()
        if len(version) != 32 or any(ch not in "abcdef0123456789" for ch in version):
            return None
        folder = root / version
        checks = json.loads((folder / "checksums.json").read_text(encoding="utf-8"))
        if set(checks) == FILES and all(_digest(folder / k) == checks[k] for k in FILES):
            return folder
    except (OSError, ValueError, TypeError):
        return None
    return None


def prepare(settings, auth=None):
    """Сбой обновления не заменяет последнюю проверенную версию."""
    offline = settings.kb_mode == "offline"
    inputs = Path("configs/policy_queries.json").read_bytes()
    source = (
        "file:" + _digest(settings.kb_file)
        if offline
        else "stand:" + settings.mpx_host.strip().lower()
    )
    key = hashlib.sha256(FORMAT + source.encode() + inputs).hexdigest()
    root = CACHE / key
    existing = None if settings.kb_mode == "refresh" else _cached(root)
    if existing:
        log.info("Используется кеш БЗ %s", existing)
        return existing / "event_policies.json"

    root.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=root, prefix="build-") as work:
        staging = Path(work)
        archive = settings.kb_file if offline else staging / "export.kb"
        if not offline:
            export(settings, auth, archive)
        log.info("Чтение архива и построение связей")
        files = generate(read_catalog(archive), json.loads(inputs.decode("utf-8-sig")))
        configs = staging / "configs"
        configs.mkdir()
        for name, data in files.items():
            (configs / name).write_text(
                json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        checks = {name: _digest(configs / name) for name in FILES}
        (configs / "checksums.json").write_text(json.dumps(checks), encoding="utf-8")
        # Даже при неизменном контенте refresh заново строит связи. Не копим
        # одинаковые версии на диске после каждого запуска.
        previous = _cached(root)
        if previous and checks == json.loads((previous / "checksums.json").read_text("utf-8")):
            log.info("Конфиги БЗ проверены, изменений нет: %s", previous)
            return previous / "event_policies.json"
        version = uuid4().hex
        result = root / version
        configs.rename(result)
        pointer = staging / "new"
        pointer.write_text(version, encoding="ascii")
        os.replace(pointer, root / "current")
    log.info("Конфиги БЗ готовы: %s", result)
    return result / "event_policies.json"


def use_export(settings):
    # Явные параметры оператора имеют приоритет над автоматической загрузкой.
    return (
        settings.kb_mode == "offline"
        or (settings.kb_mode == "refresh" and "kb_mode" in settings.model_fields_set)
        or settings.kb_only
        or (settings.kb_check_mode and "event_policies_file" not in settings.model_fields_set)
    )
