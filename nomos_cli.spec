# -*- mode: python ; coding: utf-8 -*-
"""Единый exe консольной версии.

Собирается не руками, а скриптом: python tools/make_cli_release.py —
он прогоняет тесты, зовёт PyInstaller и складывает папку поставки.
Напрямую тоже можно: pyinstaller nomos_cli.spec

Шаблоны внутри exe используются только для недостающих файлов configs/.
"""

import os

# Ресурс версии Windows: CI подставляет путь, локальная сборка обходится без него
VERSION_FILE = os.environ.get("NOMOS_VERSION_FILE") or None

a = Analysis(
    ["Nomos.py"],
    pathex=["."],
    binaries=[],
    datas=[("configs/" + name, "defaults") for name in (
        "asset_ids.txt", "assets_filters.json", "bad_asset_file.json", "dynamic_groups.txt",
        "event_policies.json", "example.config.env", "packages_names.json",
        "policy_queries.json", "subrules.json", "table_filters.json", "table_mapping.json",
    )],
    # Подгружается динамически, статический анализ не видит
    hiddenimports=[
        "sqlite3", "xlsxwriter", "encodings.idna", "yaml", "yaml._yaml",
        "pydantic_settings", "pydantic_core", "aiohttp", "backoff", "requests",
        "urllib3", "certifi", "tqdm", "tzdata",
    ],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    # Веб-пакеты в консольной версии не нужны даже если стоят в окружении
    excludes=[
        "tkinter", "matplotlib", "numpy", "pandas", "pytest", "PIL",
        "fastapi", "uvicorn", "starlette", "lib.events_dl", "lib.test_bot",
        "datalake_client", "pyminizip", "pip",
    ],
    noarchive=False,
)

pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name=os.environ.get("NOMOS_EXE_NAME", "NomosCLI"),
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    runtime_tmpdir=None,
    console=True,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    version=VERSION_FILE,
)
