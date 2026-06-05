#!/usr/bin/env python3
"""
Build and setup script for the Advanced Web Scraper project.

This script orchestrates the build process:
1. Sets up the database schema
2. Seeds initial data
3. Runs smoke tests
4. Optionally runs the full ETL pipeline

Run with: python build.py
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

# Get the project root directory
PROJECT_ROOT = Path(__file__).parent.resolve()


def run_command(cmd: list[str], description: str) -> bool:
    """Execute a shell command and report status.

    Args:
        cmd: Command as a list (e.g., ["python", "-m", "tests.smoke_test_db"])
        description: Human-readable description of what's running

    Returns:
        True if successful, False otherwise
    """
    print(f"\n{'=' * 70}")
    print(f"[>] {description}...")
    print(f"{'=' * 70}")

    try:
        result = subprocess.run(cmd, cwd=PROJECT_ROOT, check=True)
        print(f"[OK] {description} completed successfully.\n")
        return True
    except subprocess.CalledProcessError as e:
        print(f"[FAIL] {description} failed with exit code {e.returncode}")
        return False
    except Exception as e:
        print(f"[FAIL] {description} encountered an error: {e}")
        return False


def main() -> int:
    """Execute the full build workflow."""
    print("\n" + "=" * 70)
    print("  Advanced Web Scraper - Build & Setup")
    print("=" * 70)

    # Step 1: Check dependencies
    print("\n[OK] Checking project structure...")
    if not (PROJECT_ROOT / "requirements.txt").exists():
        print("[FAIL] requirements.txt not found!")
        return 1

    # Step 2: Install dependencies
    if not run_command(
        [sys.executable, "-m", "pip", "install", "-q", "-r", "requirements.txt"],
        "Installing Python dependencies",
    ):
        print("[WARN] Dependency installation had issues, continuing anyway...\n")

    # Step 3: Run smoke test (verifies DB connectivity)
    if not run_command(
        [sys.executable, "-m", "tests.smoke_test_db"],
        "Running database smoke test",
    ):
        print("\n[FAIL] Database connectivity test failed.")
        print("  Please ensure:")
        print("  1. Docker SQL Server container is running")
        print("  2. .env file is configured correctly")
        return 1

    # Step 4: Show next steps
    print("\n" + "=" * 70)
    print("  Build Complete!")
    print("=" * 70)
    print("\nNext steps:")
    print("  1. Run the full ETL pipeline:")
    print("     python -m src.pipeline")
    print("\n  2. Or start the GUI immediately:")
    print("     python -m src.web.app")
    print("\n  3. Then open: http://127.0.0.1:5000")
    print("\n[OK] Your project is ready to use!")
    print("=" * 70 + "\n")

    return 0


if __name__ == "__main__":
    sys.exit(main())
