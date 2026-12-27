"""Run unittest in a real isolated temporary root, without weakening Git guards."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from nginx_qa.workspace_manager import ManagedWorkspaceManager


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--temp-root", type=Path, required=True,
                        help="Writable directory outside all Git repositories")
    parser.add_argument("tests", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    root = args.temp_root.resolve(strict=True)
    ManagedWorkspaceManager._assert_no_parent_repository(root, include_candidate=True)
    with tempfile.TemporaryDirectory(prefix="nginxqa-regression-", dir=root) as directory:
        environment = dict(os.environ, TMPDIR=directory, TEMP=directory, TMP=directory)
        return subprocess.call([sys.executable, "-m", "unittest",
                                *(args.tests or ["discover", "-s", "tests", "-v"])],
                               env=environment)


if __name__ == "__main__":
    raise SystemExit(main())
