"""Dashboard durum rozetleri ve demo operasyon yardımcılarına yönelik birim testleri."""

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.append(str(PROJECT_ROOT / "src"))

from demo_operations import DEMO_FAULT_SCENARIOS, FRESHNESS_UTC_EXPR


def test_freshness_utc_expression_guards_negative_delay():
    """Gecikme SQL ifadesinin UTC hizalaması ve negatif değer koruması içerdiğini doğrular."""
    assert "AT TIME ZONE 'UTC'" in FRESHNESS_UTC_EXPR
    assert "GREATEST(0" in FRESHNESS_UTC_EXPR


def test_demo_fault_scenarios_catalog():
    """Dashboard operasyonel demo menüsünde beklenen 5 arıza senaryosunun bulunduğunu doğrular."""
    codes = set(DEMO_FAULT_SCENARIOS.values())
    assert codes == {
        "NULL_SPIKE",
        "DUPLICATE_RETRY",
        "BUSINESS_RULE",
        "ORPHAN_FK",
        "SOURCE_DELAY",
    }
