from __future__ import annotations

import hashlib
from typing import Iterable


def key_token(key: str) -> int:
    digest = hashlib.sha256(key.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") & ((1 << 63) - 1)


def vnode_token(node_id: str, index: int) -> int:
    digest = hashlib.sha256(f"{node_id}:{index}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") & ((1 << 63) - 1)


def walk_replicas(
    token: int,
    ring: list[tuple[int, str]],
    rf: int,
) -> list[str]:
    """ring is sorted (token, node_id). Return up to rf distinct node_ids clockwise."""
    if not ring or rf <= 0:
        return []
    n = len(ring)
    start = 0
    for i, (tok, _) in enumerate(ring):
        if tok >= token:
            start = i
            break
    else:
        start = 0
    out: list[str] = []
    seen: set[str] = set()
    for j in range(n * 2):
        node_id = ring[(start + j) % n][1]
        if node_id in seen:
            continue
        seen.add(node_id)
        out.append(node_id)
        if len(out) >= rf:
            break
    return out
