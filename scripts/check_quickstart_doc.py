"""Verify the README example and execute the quickstart guide verbatim.

The guide promises its snippets are copy-pasteable and form one continuous
session; this script holds it to that. Runs in a temporary working directory
so the docs' relative archive paths never touch user data. The README example
must match its expected stdout on both first run and replay.

Usage: python scripts/check_quickstart_doc.py
"""

from __future__ import annotations

import io
import os
import re
import sys
import tempfile
import textwrap
from contextlib import redirect_stdout
from pathlib import Path

PYTHON_BLOCK_RE = re.compile(r"```python\n(.*?)```", re.DOTALL)
EXPECTED_OUTPUT_RE = re.compile(r"Expected output:\s*```text\n(.*?)```", re.DOTALL)


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    readme = root / "README.md"
    readme_text = readme.read_text(encoding="utf-8")
    readme_blocks = PYTHON_BLOCK_RE.findall(readme_text)
    expected_outputs = EXPECTED_OUTPUT_RE.findall(readme_text)
    if len(readme_blocks) != 1 or len(expected_outputs) != 1:
        print("expected exactly one README Python example and expected output block")
        return 1

    cwd = os.getcwd()
    try:
        os.chdir(tempfile.mkdtemp(prefix="foreledger_readme_doc_"))
        for attempt in ("first run", "replay"):
            output = io.StringIO()
            with redirect_stdout(output):
                exec(compile(readme_blocks[0], str(readme), "exec"), {"__name__": "__main__"})
            if output.getvalue() != expected_outputs[0]:
                print(f"README output mismatch on {attempt}")
                print(f"expected: {expected_outputs[0]!r}")
                print(f"actual:   {output.getvalue()!r}")
                return 1
    finally:
        os.chdir(cwd)
    print("README example matches expected output on first run and replay")

    guide = root / "docs" / "quickstart.md"
    blocks = PYTHON_BLOCK_RE.findall(guide.read_text(encoding="utf-8"))
    if not blocks:
        print("no python blocks found in the quickstart guide")
        return 1

    # blocks nested in list items carry the list indentation
    session = "\n\n".join(textwrap.dedent(block) for block in blocks)
    workdir = tempfile.mkdtemp(prefix="foreledger_quickstart_doc_")
    cwd = os.getcwd()
    try:
        os.chdir(workdir)
        exec(compile(session, str(guide), "exec"), {"__name__": "__main__"})
    finally:
        os.chdir(cwd)
    print(f"quickstart guide executed: {len(blocks)} snippets, one continuous session")
    return 0


if __name__ == "__main__":
    sys.exit(main())
