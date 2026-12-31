"""
Unit tests — Bronze: quarantine_rule().

No SparkSession needed — quarantine_rule() is plain Python, 
not a DataFrame operation. 
"""

import pytest

from logic import quarantine_rule


def test_quarantine_rule_combines_multiple_rules():
    rules = {
        "valid_purchase_id": "after.purchase_id IS NOT NULL",
        "valid_total_amount": "after.total_amount IS NULL OR after.total_amount >= 0",
    }

    result = quarantine_rule(rules)

    assert result == "NOT(after.purchase_id IS NOT NULL AND after.total_amount IS NULL OR after.total_amount >= 0)"


def test_quarantine_rule_rejects_empty_dict():
    # an empty rules dict used to silently produce "NOT()" — invalid SQL, 
    # not "nothing fails." 
    with pytest.raises(ValueError, match="requires at least one rule"):
        quarantine_rule({})





        
