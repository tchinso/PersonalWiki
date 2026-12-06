"""Run the original Python tests or assemble an isolated legacy Windows build."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


REFERENCE = Path(__file__).resolve().parent
ROOT = REFERENCE.parents[1]
MODULES = ("app.py", "language_tools.py", "markdown_engine.py", "personal_wiki_db_fix.py")


def stage_sources(destination):
    for resource in ("templates", "static", "img"):
        shutil.copytree(ROOT / resource, destination / resource)
    for name in MODULES:
        shutil.copy2(REFERENCE / name, destination)
    for path in (ROOT / "tests").glob("test_*.py"):
        if path.is_file():
            (destination / "tests").mkdir(exist_ok=True)
            shutil.copy2(path, destination / "tests")


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("test", "build", "serve"))
    parser.add_argument("--output", type=Path, help="new directory for the legacy binaries")
    args = parser.parse_args()
    if args.command == "build" and args.output is None:
        parser.error("build requires --output")
    output = args.output.resolve() if args.output else None
    if args.command == "build" and (output / "PersonalWiki").exists():
        parser.error("the output already contains a PersonalWiki directory")
    env = {**os.environ, "PYTHONUTF8": "1", "PYTHONDONTWRITEBYTECODE": "1"}
    with tempfile.TemporaryDirectory(prefix="personalwiki-reference-") as scratch:
        stage = Path(scratch)
        stage_sources(stage)
        if args.command == "test":
            command = [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"]
            subprocess.run(command, cwd=stage, env=env, check=True)
        elif args.command == "serve":
            for resource in ("doc",):
                shutil.copytree(ROOT / resource, stage / resource)
            shutil.copy2(ROOT / "wikisettings.cfg", stage)
            print(f"Reference data is staged in {stage}", flush=True)
            subprocess.run([sys.executable, "app.py"], cwd=stage, env=env, check=True)
        else:
            PyInstaller = [sys.executable, "-m", "PyInstaller", "--noconfirm", "--log-level", "WARN",
                           "--workpath", str(stage / "work"), "--specpath", str(stage / "spec"),
                           "--icon", str(stage / "img" / "icon.ico")]
            add_data = []
            for resource in ("templates", "static", "img"):
                add_data.extend(["--add-data", f"{stage / resource};{resource}"])
            subprocess.run([*PyInstaller, "--onedir", "--name", "PersonalWiki", "--distpath", str(output),
                            *add_data, str(stage / "app.py")], cwd=stage, env=env, check=True)
            subprocess.run([*PyInstaller, "--onefile", "--name", "PersonalWikiDBFix",
                            "--distpath", str(output / "PersonalWiki"), str(stage / "personal_wiki_db_fix.py")],
                           cwd=stage, env=env, check=True)


if __name__ == "__main__":
    run()
