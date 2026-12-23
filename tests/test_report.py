"""The committed results/ must match the pipeline, and the README's counts too.

The README quotes four counts from a run (1,676 clean orders, 24 rejected, 218
customer versions, 4,221 fact rows). These tests make those claims checkable:
they recompute the files and compare, and they assert the numbers themselves.
"""

import csv
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import report

RESULTS = ROOT / "results"


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    out = tmp_path_factory.mktemp("results")
    con = report.build_con()
    counts = report.layer_counts(con)
    checks_rows = report.quality_checks(con)
    recovery = report.recovery_state(con)
    (out / "summary.md").write_text(report.render_summary(counts, checks_rows, recovery))
    for name, rows in [("layer_counts", counts), ("quality_checks", checks_rows),
                       ("recovery_state", recovery)]:
        with open(out / f"{name}.csv", "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    return out, counts, checks_rows, recovery


def test_every_quality_check_passes(built):
    _, _, checks_rows, _ = built
    assert len(checks_rows) == 16
    assert [c for c in checks_rows if c["status"] != "PASS"] == []


def test_counts_match_the_numbers_the_readme_quotes(built):
    _, counts, _, _ = built
    by_table = {r["table"]: r["rows"] for r in counts}
    assert by_table["silver_orders"] == 1676      # clean orders
    assert by_table["silver_rejected_orders"] == 24
    assert by_table["dim_customer"] == 218        # customer versions
    assert by_table["fact_sales"] == 4221         # fact rows


def test_rejected_orders_stay_quarantined(built):
    _, _, _, recovery = built
    pending = [r for r in recovery if r["recovery_state"] == "pending"]
    assert pending and pending[0]["orders"] == 24
    # Nothing was recovered in these two batches: customer 999 never arrives.
    assert not [r for r in recovery if r["recovery_state"] == "recovered"]


def test_summary_states_the_check_result(built):
    out, _, checks_rows, _ = built
    text = (out / "summary.md").read_text()
    assert f"{len(checks_rows)} checks from `sql/04_checks.sql`, 0 failing" in text
    assert "Every check passes." in text


def test_committed_results_match_a_fresh_run(built):
    out, _, _, _ = built
    if not RESULTS.exists():
        pytest.skip("results/ not present in this checkout")
    for name in ("layer_counts.csv", "quality_checks.csv", "recovery_state.csv",
                 "summary.md"):
        assert (out / name).read_text() == (RESULTS / name).read_text(), (
            f"{name} has drifted from the pipeline; rerun python report.py"
        )
