"""
Data quality suite tests — runs without PySpark or Delta Lake installed.
"""
import sys
import types


# ---------------------------------------------------------------------------
# Mock PySpark
# ---------------------------------------------------------------------------
def _mock(name, attrs=None):
    parts = name.split(".")
    for i in range(len(parts)):
        full = ".".join(parts[: i + 1])
        if full not in sys.modules:
            m = types.ModuleType(full)
            sys.modules[full] = m
            if i > 0:
                setattr(sys.modules[".".join(parts[:i])], parts[i], m)
    if attrs:
        for k, v in attrs.items():
            setattr(sys.modules[name], k, v)

_mock("pyspark")
_mock("pyspark.sql")
_mock("pyspark.sql.functions")
_mock("pyspark.sql.types")
_mock("pyspark.sql.window")
_mock("delta")
_mock("delta.tables")

# ---------------------------------------------------------------------------
import pytest
from src.quality.expectations import QualityRule, QualityReport, QualitySuite


# ---------------------------------------------------------------------------
# QualityRule
# ---------------------------------------------------------------------------

def test_rule_name_not_null():
    r = QualityRule(column="order_id", check="not_null")
    assert r.name == "not_null(order_id)"


def test_rule_name_unique():
    r = QualityRule(column="email", check="unique")
    assert r.name == "unique(email)"


def test_rule_default_threshold():
    r = QualityRule(column="col", check="min", param=0)
    assert r.threshold == 1.0


def test_rule_custom_threshold():
    r = QualityRule(column="col", check="regex", threshold=0.95, param=r".+@.+")
    assert r.threshold == 0.95


# ---------------------------------------------------------------------------
# QualityReport
# ---------------------------------------------------------------------------

def test_report_pass_rate_all_pass():
    r = QualityReport(passed=["a", "b", "c"], failed=[])
    assert r.pass_rate == pytest.approx(1.0)


def test_report_pass_rate_all_fail():
    r = QualityReport(passed=[], failed=["a", "b"])
    assert r.pass_rate == pytest.approx(0.0)


def test_report_pass_rate_half():
    r = QualityReport(passed=["a"], failed=["b"])
    assert r.pass_rate == pytest.approx(0.5)


def test_report_pass_rate_empty():
    r = QualityReport()
    assert r.pass_rate == pytest.approx(1.0)


def test_report_summary_shows_pass():
    r = QualityReport(
        rules=[QualityRule("id", "not_null")],
        passed=["not_null(id)"],
        failed=[],
        scores={"not_null(id)": 1.0},
    )
    s = r.summary()
    assert "PASS" in s
    assert "not_null(id)" in s
    assert "1.000" in s


def test_report_summary_shows_fail():
    r = QualityReport(
        rules=[QualityRule("amount", "min", param=0)],
        passed=[],
        failed=["min(amount)"],
        scores={"min(amount)": 0.85},
    )
    s = r.summary()
    assert "FAIL" in s


# ---------------------------------------------------------------------------
# QualitySuite — delta_utils smoke tests
# ---------------------------------------------------------------------------

def test_suite_initialization():
    rules = [
        QualityRule("order_id", "not_null"),
        QualityRule("email",    "regex", threshold=0.95, param=r".+@.+"),
    ]
    suite = QualitySuite(rules)
    assert len(suite.rules) == 2


def test_quality_rule_check_types():
    valid_checks = ["not_null", "unique", "min", "max", "regex"]
    for check in valid_checks:
        r = QualityRule("col", check, param=0 if check in ("min", "max") else None)
        assert r.check == check
