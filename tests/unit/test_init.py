import json

import pytest

from dbt_coverage import (
    Catalog,
    CoverageDiff,
    CoverageReport,
    CoverageType,
    OutputFormat,
    do_compute,
)


@pytest.mark.parametrize("cov_type", [CoverageType.DOC, CoverageType.TEST])
def test_coverage_report_with_zero_tables(cov_type):
    """Tests that CoverageReport handles a catalog with 0 tables without division by zero."""

    empty_catalog = Catalog(sources={}, models={}, seeds={}, snapshots={})

    coverage_report = CoverageReport.from_catalog(empty_catalog, cov_type)

    assert len(coverage_report.covered) == 0
    assert coverage_report.hits == 0
    assert len(coverage_report.total) == 0
    assert coverage_report.coverage is None
    assert len(coverage_report.misses) == 0
    assert coverage_report.subentities == {}


@pytest.mark.parametrize("cov_type", [CoverageType.DOC, CoverageType.TEST])
def test_coverage_diff_with_zero_tables(cov_type):
    empty_catalog = Catalog(sources={}, models={}, seeds={}, snapshots={})
    coverage_report_1 = CoverageReport.from_catalog(empty_catalog, cov_type)
    coverage_report_2 = CoverageReport.from_catalog(empty_catalog, cov_type)

    diff = CoverageDiff(coverage_report_1, coverage_report_2)

    assert len(diff.new_misses) == 0


def write_artifacts(run_artifacts_dir, documented_columns):
    """Writes manifest.json and catalog.json of one model with columns ``a`` and ``b``."""

    unique_id = "model.project.my_model"
    columns = {
        name: {"name": name, "description": "Docs" if name in documented_columns else ""}
        for name in ("a", "b")
    }
    manifest = {
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
        },
        "sources": {},
        "nodes": {
            unique_id: {
                "unique_id": unique_id,
                "resource_type": "model",
                "schema": "main",
                "name": "my_model",
                "original_file_path": "models/my_model.sql",
                "columns": columns,
            }
        },
    }
    catalog = {"sources": {}, "nodes": {unique_id: {"unique_id": unique_id, "columns": columns}}}

    (run_artifacts_dir / "manifest.json").write_text(json.dumps(manifest))
    (run_artifacts_dir / "catalog.json").write_text(json.dumps(catalog))


def compute_with_fail_compare(tmp_path, documented_before, documented_after, **kwargs):
    before = tmp_path / "before.json"
    write_artifacts(tmp_path, documented_before)
    do_compute(run_artifacts_dir=tmp_path, cov_report=before)

    write_artifacts(tmp_path, documented_after)
    return do_compute(
        run_artifacts_dir=tmp_path,
        cov_report=tmp_path / "after.json",
        cov_fail_compare=before,
        **kwargs,
    )


@pytest.mark.parametrize("documented_after", [["a"], ["a", "b"]])
def test_cov_fail_compare_passes_when_coverage_does_not_decrease(tmp_path, documented_after):
    report = compute_with_fail_compare(tmp_path, ["a"], documented_after)

    assert len(report.covered) == len(documented_after)


def test_cov_fail_compare_fails_when_coverage_decreases(tmp_path):
    with pytest.raises(RuntimeError, match="Coverage decreased from 100.00% to 50.00%"):
        compute_with_fail_compare(tmp_path, ["a", "b"], ["a"])


@pytest.mark.parametrize(
    "output_format, header",
    [
        (OutputFormat.STRING_TABLE, "              before     after            +/-"),
        (OutputFormat.MARKDOWN_TABLE, "|     | before (%) | after (%) |"),
    ],
)
def test_cov_fail_compare_uses_output_format(tmp_path, capsys, output_format, header):
    compute_with_fail_compare(tmp_path, ["a"], ["a"], output_format=output_format)

    assert header in capsys.readouterr().out.splitlines()
