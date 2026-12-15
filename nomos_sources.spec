# -*- mode: python ; coding: utf-8 -*-
"""Автономная утилита отчёта EPS для Windows и Linux."""

a = Analysis(
    ["NomosSources.py"],
    hiddenimports=["certifi", "dotenv", "xlsxwriter", "encodings.idna"],
    excludes=["tkinter", "pytest", "pandas", "numpy", "matplotlib", "pip"],
)
pyz = PYZ(a.pure)
exe = EXE(
    pyz, a.scripts, a.binaries, a.datas, [],
    name="NomosSources", console=True, upx=False,
)
