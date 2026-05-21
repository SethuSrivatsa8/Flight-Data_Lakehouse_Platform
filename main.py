"""Run the local Bronze -> Silver -> Gold flight lakehouse pipeline.

Starts MinIO when needed, then executes each layer in order using the same
Python interpreter as this script. Use --print-only to inspect the runbook.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from typing import Optional
from urllib.error import URLError
from urllib.request import urlopen
from pathlib import Path


ROOT = Path(__file__).resolve().parent
MINIO_DIR = Path(r"C:\minio")
MINIO_CONSOLE_URL = "http://localhost:9001"
MINIO_API_URL = "http://localhost:9000/minio/health/live"

MINIO_STEPS = [
    f"cd {MINIO_DIR}",
    'minio server ./data --console-address ":9001"',
]

PIPELINE_STEPS = [
    {
        "module": "Bronze",
        "cwd": ROOT / "bronze",
        "commands": [
            "python generate_config.py",
            "python ingest.py --config ingestion_config.json",
        ],
    },
    {
        "module": "Silver",
        "cwd": ROOT / "silver",
        "commands": [
            "python silver_config.py",
            "python silver_transform.py",
        ],
    },
    {
        "module": "Gold",
        "cwd": ROOT / "gold",
        "commands": [
            "python gold_config.py",
            "python gold_transform.py",
        ],
    },
]


def print_runbook() -> None:
    """Print the exact module-wise run order."""
    print()
    print("=" * 72)
    print("FLIGHT DATA LAKEHOUSE PLATFORM - MODULE-WISE RUN ORDER")
    print("=" * 72)
    print()
    print("1. Start MinIO first in a separate PowerShell terminal")
    for command in MINIO_STEPS:
        print(f"   {command}")
    print()
    print("   MinIO console: http://localhost:9001")
    print("   Keep this terminal open while the pipeline runs.")
    print()

    for index, step in enumerate(PIPELINE_STEPS, start=2):
        print(f"{index}. {step['module']} layer")
        print(f"   cd {step['cwd']}")
        for command in step["commands"]:
            print(f"   {command}")
        print()

    print("Full order:")
    print("  MinIO -> Bronze config -> Bronze ingestion -> Silver config ->")
    print("  Silver transform -> Gold config -> Gold transform")
    print()
    print("Run everything:")
    print("  python main.py")
    print()
    print("Print this command list only:")
    print("  python main.py --print-only")
    print()


def run_command(command: str, cwd: Path) -> None:
    """Run one command and stop immediately on failure."""
    print(f"\n[{cwd.name}] {command}")
    result = subprocess.run(command, cwd=cwd, shell=True, env=os.environ.copy())
    if result.returncode != 0:
        raise SystemExit(result.returncode)


def run_python(script: str, cwd: Path, *args: str) -> None:
    """Run a Python module script with the same interpreter used for main.py."""
    command = " ".join([f'"{sys.executable}"', script, *args])
    run_command(command, cwd)


def wait_for_minio(timeout_seconds: int = 45) -> bool:
    """Wait until MinIO's health endpoint responds."""
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        try:
            with urlopen(MINIO_API_URL, timeout=2) as response:
                if 200 <= response.status < 500:
                    return True
        except URLError:
            time.sleep(1)
        except Exception:
            time.sleep(1)
    return False


def minio_command() -> str:
    """Return the best MinIO command for the local Windows install."""
    for name in ("minio.exe", "minio"):
        candidate = MINIO_DIR / name
        if candidate.exists():
            return f'.\\{name} server ./data --console-address ":9001"'
    return 'minio server ./data --console-address ":9001"'


def start_minio() -> Optional[subprocess.Popen]:
    """
    Start MinIO as a background process.

    The process stays alive while this Python process is running. If MinIO is
    already running, the health check below will pass and the pipeline continues.
    """
    if wait_for_minio(timeout_seconds=3):
        print(f"MinIO already running: {MINIO_CONSOLE_URL}")
        return None

    print(f"Starting MinIO from {MINIO_DIR}")
    if not MINIO_DIR.exists():
        raise SystemExit(f"MinIO directory not found: {MINIO_DIR}")

    process = subprocess.Popen(
        minio_command(),
        cwd=MINIO_DIR,
        shell=True,
        env=os.environ.copy(),
    )

    if not wait_for_minio():
        process.terminate()
        raise SystemExit("MinIO did not become ready on http://localhost:9000")

    print(f"MinIO ready: {MINIO_CONSOLE_URL}")
    return process


def run_pipeline() -> None:
    """
    Start MinIO, then run Bronze, Silver, and Gold commands in order.
    """
    minio_process = start_minio()
    try:
        run_python("generate_config.py", ROOT / "bronze")
        run_python("ingest.py", ROOT / "bronze", "--config", "ingestion_config.json")

        run_python("silver_config.py", ROOT / "silver")
        run_python("silver_transform.py", ROOT / "silver")

        run_python("gold_config.py", ROOT / "gold")
        run_python("gold_transform.py", ROOT / "gold")

        print("\nPipeline complete.")
    finally:
        if minio_process is not None:
            print("Stopping MinIO started by main.py")
            minio_process.terminate()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Start MinIO and run the Flight Data Lakehouse pipeline.",
    )
    parser.add_argument(
        "--print-only",
        action="store_true",
        help="Only print the module-wise command order.",
    )
    args = parser.parse_args()

    if args.print_only:
        print_runbook()
    else:
        run_pipeline()


if __name__ == "__main__":
    main()
