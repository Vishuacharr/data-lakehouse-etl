"""
Data quality suite using Great Expectations style checks.

Provides row-level and aggregate quality rules without requiring
the full GE library — implemented with pure PySpark assertions.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class QualityRule:
    """Defines a single data quality check."""
    column: str
    check: str                   # "not_null" | "unique" | "min" | "max" | "regex"
    threshold: float = 1.0       # Fraction of rows that must pass (0-1)
    param: Optional[Any] = None  # e.g. min value, max value, regex pattern

    @property
    def name(self) -> str:
        return f"{self.check}({self.column})"


@dataclass
class QualityReport:
    """Aggregated results from running a quality suite."""
    rules: List[QualityRule] = field(default_factory=list)
    passed: List[str] = field(default_factory=list)
    failed: List[str] = field(default_factory=list)
    scores: Dict[str, float] = field(default_factory=dict)

    @property
    def pass_rate(self) -> float:
        total = len(self.passed) + len(self.failed)
        return len(self.passed) / total if total else 1.0

    def summary(self) -> str:
        lines = [
            f"Quality Report: {len(self.passed)}/{len(self.rules)} checks passed  "
            f"(pass rate: {self.pass_rate:.1%})"
        ]
        for rule in self.rules:
            status = "PASS" if rule.name in self.passed else "FAIL"
            score = self.scores.get(rule.name, 0.0)
            lines.append(f"  [{status}] {rule.name}: {score:.3f} (threshold: {rule.threshold:.2f})")
        return "\n".join(lines)


class QualitySuite:
    """Run a set of QualityRules against a PySpark DataFrame."""

    def __init__(self, rules: List[QualityRule]):
        self.rules = rules

    def run(self, df) -> QualityReport:
        from pyspark.sql import functions as F  # type: ignore

        report = QualityReport(rules=list(self.rules))
        total = df.count()

        for rule in self.rules:
            score = self._evaluate(df, rule, total, F)
            report.scores[rule.name] = score
            if score >= rule.threshold:
                report.passed.append(rule.name)
            else:
                report.failed.append(rule.name)

        return report

    def _evaluate(self, df, rule: QualityRule, total: int, F) -> float:
        if total == 0:
            return 1.0

        col = rule.column
        if rule.check == "not_null":
            passing = df.filter(F.col(col).isNotNull()).count()
        elif rule.check == "unique":
            passing = df.select(col).distinct().count()
            return passing / total
        elif rule.check == "min":
            passing = df.filter(F.col(col) >= rule.param).count()
        elif rule.check == "max":
            passing = df.filter(F.col(col) <= rule.param).count()
        elif rule.check == "regex":
            passing = df.filter(F.col(col).rlike(rule.param)).count()
        else:
            raise ValueError(f"Unknown check type: {rule.check!r}")

        return passing / total
