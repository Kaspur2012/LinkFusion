# -*- mode: python ; coding: utf-8 -*-
"""
LinkFusion PyInstaller spec file

Build: pyinstaller LinkFusion.spec
Run:   dist\LinkFusion\LinkFusion.exe (as Administrator)
"""

from PyInstaller.utils.hooks import collect_all

# Collect linkfusion local package
linkfusion_datas, linkfusion_binaries, linkfusion_hiddenimports = collect_all('linkfusion')

# Add source data (local package not in site-packages)
src_datas = [
    ('src/linkfusion', 'linkfusion'),
    ('src/linkfusion/gui', 'linkfusion/gui'),
]

a = Analysis(
    ['main.py'],
    pathex=['D:\\pi_project\\LinkFusion'],
    binaries=linkfusion_binaries,
    datas=linkfusion_datas + src_datas,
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
