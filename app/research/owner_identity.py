"""Map CadenceDesk user ids onto private research owner ids."""
from __future__ import annotations

import hashlib

from app.research.owner_store import OWNER_RE, OwnerError, validate_owner


def owner_from_user_id(user_id: str) -> str:
    raw = (user_id or "").strip().lower()
    if not raw:
        raise OwnerError("research user id is required")
    if OWNER_RE.match(raw):
        return validate_owner(raw)
    digest = hashlib.sha256(raw.encode()).hexdigest()[:31]
    return validate_owner("u" + digest)
