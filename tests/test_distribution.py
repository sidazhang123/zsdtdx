"""离线检查 PyPI 发布边界，使用临时构建目录，不改写本地 dist。"""

import shutil
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path

import pytest


def test_distribution_excludes_tests_and_keeps_runtime(tmp_path):
    """从含测试脚本的源码构建 sdist，再从 sdist 构建 wheel，核对随包文件。"""
    pytest.importorskip("build", reason="打包检查需安装 Python build 工具")
    root = Path(__file__).resolve().parents[1]
    for name in (
        "pyproject.toml",
        "MANIFEST.in",
        "README.md",
        "CHANGELOG.md",
        "LICENSE",
        "THIRD_PARTY_NOTICES.md",
    ):
        shutil.copyfile(root / name, tmp_path / name)

    shutil.copytree(
        root / "src/zsdtdx",
        tmp_path / "src/zsdtdx",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )
    # 测试只需复刻文件名，覆盖自动发现和清单显式收录，不复制抓包等产物。
    for folder in ("tests", "tests/manual"):
        (tmp_path / folder).mkdir()
        for script in (root / folder).glob("*.py"):
            (tmp_path / folder / script.name).touch()
    subprocess.run(
        [sys.executable, "-m", "build", "--no-isolation"],
        cwd=tmp_path,
        check=True,
    )
    dist = tmp_path / "dist"
    with tarfile.open(next(dist.glob("*.tar.gz"))) as archive:
        source = {item.name.split("/", 1)[1] for item in archive if item.isfile()}
    with zipfile.ZipFile(next(dist.glob("*.whl"))) as archive:
        wheel = set(archive.namelist())

    expected = {
        path.relative_to(root / "src").as_posix()
        for path in (root / "src/zsdtdx").rglob("*.py")
    }
    for files, prefix in ((source, "src/"), (wheel, "")):
        assert not any(
            {"test", "tests", "manual"} & set(name.split("/")) for name in files
        )
        assert {name for name in files if name.endswith(".py")} == {
            prefix + name for name in expected
        }
        assert prefix + "zsdtdx/config.yaml" in files
