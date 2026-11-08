# -*- mode: python ; coding: utf-8 -*-
"""
LinkFusion PyInstaller spec file

Build: pyinstaller LinkFusion.spec
Run:   dist\LinkFusion\LinkFusion.exe (as Administrator)
"""

from PyInstaller.utils.hooks import collect_all
import os

# linkfusion lives in src/ and is not an installed distribution, so it has to
# be on the analysis path. Without this PyInstaller cannot resolve
# `from linkfusion... import ...`, follows nothing past main.py, and quietly
# builds an exe that contains no PyQt6 at all: the GUI reports 'GUI not
# available' into a console that a windowed build does not have, so
# double-clicking the app appears to do nothing. Collecting the package as
# loose .py files (the previous workaround) made it importable at runtime but
# still left Qt itself out of the bundle.
src_dir = os.path.join(SPECPATH, 'src')

# Collect linkfusion data/binaries (empty when it is not installed; the
# modules themselves come from pathex below)
linkfusion_datas, linkfusion_binaries, linkfusion_hiddenimports = collect_all('linkfusion')

a = Analysis(
    ['main.py'],
    pathex=[SPECPATH, src_dir],
    binaries=linkfusion_binaries,
    datas=linkfusion_datas,
    hiddenimports=linkfusion_hiddenimports + [
        'linkfusion',
        'linkfusion.gui',
        'linkfusion.gui.main_window',
        'requests',
        'psutil',
    ],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[],
    noarchive=False,
    optimize=0,
)

pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name='LinkFusion',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    upx_exclude=[],
    console=False,
    disable_windowed_traceback=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
)

coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=True,
    upx_exclude=[],
    name='LinkFusion',
)
