# Functions defined here contain the logic for the SDP code in the ingestion pipeline.

def quarantine_rule(rules: dict) -> str:
    """True if any of the rules is False - the row belongs in the quarantine table."""
    if not rules:
        raise ValueError("quarantine_rule requires at least one rule.")
    return f"NOT({" AND ".join(rules.values())})"