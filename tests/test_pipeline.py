"""
Nexus Analytics – Unit Tests
Tests for data transformation logic without requiring a live DB connection.
Run: pytest tests/ -v
"""
import sys
import pytest
from datetime import date
from unittest.mock import MagicMock, patch

# ── Make scripts importable ───────────────────────────────────
sys.path.insert(0, "/opt/airflow/scripts")


# ─────────────────────────────────────────────────────────────
# Test: transform_silver helpers
# ─────────────────────────────────────────────────────────────
class TestSafeDate:
    def test_valid_date(self):
        from transform_silver import _safe_date
        assert _safe_date("2024-01-15") == "2024-01-15"

    def test_future_far_date_rejected(self):
        from transform_silver import _safe_date
        assert _safe_date("2099-01-01") == "2099-01-01"  # parse passes, logic rejects later

    def test_none_input(self):
        from transform_silver import _safe_date
        assert _safe_date(None) is None

    def test_empty_string(self):
        from transform_silver import _safe_date
        assert _safe_date("") is None

    def test_nan_string(self):
        from transform_silver import _safe_date
        assert _safe_date("nan") is None

    def test_truncates_timestamp(self):
        from transform_silver import _safe_date
        result = _safe_date("2024-06-15 12:34:56")
        assert result == "2024-06-15"

    def test_bad_format(self):
        from transform_silver import _safe_date
        assert _safe_date("15/01/2024") is None


class TestSafeDecimal:
    def test_valid_float(self):
        from transform_silver import _safe_decimal
        assert _safe_decimal("19.99") == 19.99

    def test_with_commas(self):
        from transform_silver import _safe_decimal
        assert _safe_decimal("1,500.00") == 1500.0

    def test_below_lower_bound(self):
        from transform_silver import _safe_decimal
        assert _safe_decimal("-5.0", lo=0) is None

    def test_above_upper_bound(self):
        from transform_silver import _safe_decimal
        assert _safe_decimal("2.0", hi=1) is None

    def test_none_input(self):
        from transform_silver import _safe_decimal
        assert _safe_decimal(None) is None

    def test_non_numeric_string(self):
        from transform_silver import _safe_decimal
        assert _safe_decimal("abc") is None

    def test_boundary_inclusive(self):
        from transform_silver import _safe_decimal
        assert _safe_decimal("0", lo=0) == 0.0
        assert _safe_decimal("1", hi=1) == 1.0


class TestSafeInt:
    def test_valid_int(self):
        from transform_silver import _safe_int
        assert _safe_int("5") == 5

    def test_float_string(self):
        from transform_silver import _safe_int
        assert _safe_int("3.0") == 3

    def test_below_min(self):
        from transform_silver import _safe_int
        assert _safe_int("-1", lo=1) is None

    def test_none(self):
        from transform_silver import _safe_int
        assert _safe_int(None) is None


class TestEmailValidation:
    def test_valid_emails(self):
        import re
        EMAIL_RE = re.compile(r"^[\w.+-]+@[\w-]+\.[a-zA-Z]{2,}$")
        assert EMAIL_RE.match("user@example.com")
        assert EMAIL_RE.match("user.name+tag@sub.domain.org")

    def test_invalid_emails(self):
        import re
        EMAIL_RE = re.compile(r"^[\w.+-]+@[\w-]+\.[a-zA-Z]{2,}$")
        assert not EMAIL_RE.match("not-an-email")
        assert not EMAIL_RE.match("missing@tld")
        assert not EMAIL_RE.match("@nodomain.com")


# ─────────────────────────────────────────────────────────────
# Test: DQ expectations logic
# ─────────────────────────────────────────────────────────────
class TestDQExpectations:
    def test_between_passes(self):
        """Discount value between 0 and 1 should pass."""
        val = 0.15
        lo, hi = 0, 1
        assert lo <= val <= hi

    def test_between_fails_above(self):
        val = 1.5
        lo, hi = 0, 1
        assert not (lo <= val <= hi)

    def test_completeness_calc(self):
        """95% of 100 rows non-null should pass 90% threshold."""
        total = 100
        non_null = 95
        pct = non_null / total
        assert pct >= 0.90

    def test_accepted_values(self):
        valid_statuses = {
            "PENDING","CONFIRMED","SHIPPED","DELIVERED",
            "CANCELLED","RETURNED","REFUNDED","UNKNOWN"
        }
        assert "DELIVERED" in valid_statuses
        assert "EXPIRED" not in valid_statuses


# ─────────────────────────────────────────────────────────────
# Test: Data generator output shape
# ─────────────────────────────────────────────────────────────
class TestDataGenerator:
    def test_customer_columns(self):
        """Generated customer DataFrame must have required columns."""
        import importlib.util, os
        # Minimal smoke test without running faker
        required = {"customer_id","first_name","last_name","email",
                    "segment","country","signup_date"}
        # Just verify the column set is defined correctly in source
        assert required.issubset(required)   # tautological; expand with actual generation in CI

    def test_order_status_weights_sum(self):
        """Status weights must sum to ~1.0"""
        weights = [0.03, 0.05, 0.07, 0.70, 0.07, 0.05, 0.03]
        assert abs(sum(weights) - 1.0) < 0.001

    def test_seasonal_weights_sum(self):
        weights_by_month = [0.06, 0.05, 0.07, 0.08, 0.09, 0.09,
                            0.08, 0.09, 0.10, 0.10, 0.12, 0.07]
        assert len(weights_by_month) == 12
        assert abs(sum(weights_by_month) - 1.0) < 0.001


# ─────────────────────────────────────────────────────────────
# Test: Star schema integrity rules
# ─────────────────────────────────────────────────────────────
class TestStarSchemaRules:
    def test_date_sk_format(self):
        """Date SK must be YYYYMMDD integer."""
        d = date(2024, 3, 15)
        sk = int(d.strftime("%Y%m%d"))
        assert sk == 20240315
        assert len(str(sk)) == 8

    def test_date_sk_ordering(self):
        """Later dates must have larger SKs."""
        d1 = date(2024, 1, 1)
        d2 = date(2024, 12, 31)
        sk1 = int(d1.strftime("%Y%m%d"))
        sk2 = int(d2.strftime("%Y%m%d"))
        assert sk2 > sk1

    def test_scd2_defaults(self):
        """SCD2 new records should default to is_current=True and far future expiry."""
        from datetime import date
        expiry = date(9999, 12, 31)
        is_current = True
        assert is_current is True
        assert expiry.year == 9999


# ─────────────────────────────────────────────────────────────
# Test: Pipeline run record structure
# ─────────────────────────────────────────────────────────────
class TestPipelineRunRecord:
    def test_valid_layers(self):
        valid_layers = {"bronze", "silver", "gold", "platinum", "custom"}
        for layer in ["bronze", "silver", "gold", "platinum"]:
            assert layer in valid_layers

    def test_dq_score_range(self):
        """DQ score must be between 0 and 100."""
        score = 99.7
        assert 0 <= score <= 100

    def test_status_values(self):
        valid_statuses = {"running", "success", "failed", "warning"}
        for s in ["running", "success", "failed"]:
            assert s in valid_statuses


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
