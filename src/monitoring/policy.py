"""Política de consolidação v1."""
VERSION = 1


def consolidate(checks):
    critical = [item["state"] for item in checks if item["critical"]]
    if "FAIL" in critical:
        return "FAIL"
    if "NOT_CHECKED" in critical or not critical:
        return "NOT_CHECKED"
    if any(item["state"] in {"WARNING", "FAIL"} for item in checks):
        return "WARNING"
    return "PASS"
