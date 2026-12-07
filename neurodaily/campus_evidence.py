"""Backfill historically saved campus reports with their published card evidence."""

import argparse
from collections import Counter
import json
from pathlib import Path

from .campus import REPORT_NAME, WORKSPACE_NAME, _report_time
from .campus_run_view import recover_archive_evidence
from .history import report_evidence_id
from .workspace_state import account_output


def backfill(data_dir: Path):
    counts = Counter()
    for workspace in data_dir.iterdir():
        output = workspace / "output"
        if (not WORKSPACE_NAME.fullmatch(workspace.name) or workspace.is_symlink()
                or output.is_symlink() or not output.is_dir()):
            continue
        with account_output(output):
            for report in output.glob("neurodaily_campus_*.html"):
                if (not REPORT_NAME.fullmatch(report.name) or report.name.endswith("-demo.html")
                        or report.is_symlink()):
                    continue
                if report_evidence_id(report.name):
                    counts["present"] += 1
                else:
                    indexed = recover_archive_evidence(report, _report_time(report.name))
                    counts["recovered" if indexed else "unavailable"] += 1
    return dict(counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", required=True, type=Path)
    print(json.dumps(backfill(parser.parse_args().data_dir), sort_keys=True))


if __name__ == "__main__":
    main()
