from typing import Any


def ok(data: Any = None, total: int | None = None) -> dict[str, Any]:
    """Match the Java service's Result envelope during the incremental migration."""
    return {"success": True, "errorMsg": None, "data": data, "total": total}


def fail(message: str) -> dict[str, Any]:
    return {"success": False, "errorMsg": message, "data": None, "total": None}
