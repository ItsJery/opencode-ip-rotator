import logging
import os
from pathlib import Path
import socket
import threading
import time
from typing import Dict, List, Optional

from core.config import PROXY_LIST_FILE

log = logging.getLogger("services.proxy_pool")
_proxy_pool: List[str] = []
_proxy_index = 0
_proxy_lock = threading.Lock()
_last_proxy_mtimes: Dict[Path, float] = {}
_proxy_list_loaded = False
# proxy_url -> monotonic timestamp until which the proxy is skipped after a
# connect failure. Prevents every request from re-trying known-dead proxies
# first (free-proxy lists decay fast, so most entries fail on any given day).
_proxy_cooldown_until: Dict[str, float] = {}


def _normalize_proxy(line: str) -> str:
    line = line.strip()
    if line and "://" not in line:
        return f"http://{line}"
    return line


def load_proxy_list(force: bool = False) -> None:
    global _proxy_pool, _last_proxy_mtimes, _proxy_list_loaded
    with _proxy_lock:
        files_to_check = [PROXY_LIST_FILE]
        root_file = Path(__file__).resolve().parent.parent / "proxies.txt"
        if root_file != PROXY_LIST_FILE and root_file.exists():
            files_to_check.append(root_file)

        # Per-file mtime tracking: a single shared mtime made the cache
        # miss the second file and miss env-only changes on every call.
        changed = force or not _proxy_list_loaded
        current_mtimes: Dict[Path, float] = {}
        for p_file in files_to_check:
            if p_file.exists():
                try:
                    mtime = p_file.stat().st_mtime
                except OSError:
                    continue
                current_mtimes[p_file] = mtime
                if _last_proxy_mtimes.get(p_file) != mtime:
                    changed = True
        if not changed:
            return

        proxies = []
        for p_file in files_to_check:
            if p_file.exists():
                try:
                    with open(p_file, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if line and not line.startswith("#"):
                                proxies.append(_normalize_proxy(line))
                except Exception as e:
                    log.error("Error reading proxy file %s: %s", p_file, e)

        env_proxies = os.environ.get("PROXY_LIST", "").strip()
        if env_proxies:
            for p in env_proxies.split(","):
                p = p.strip()
                if p:
                    proxies.append(_normalize_proxy(p))

        _last_proxy_mtimes = current_mtimes
        _proxy_list_loaded = True
        _proxy_pool = list(dict.fromkeys(proxies))
        # Drop cooldowns for proxies no longer in the pool.
        live = set(_proxy_pool)
        for stale in [u for u in _proxy_cooldown_until if u not in live]:
            del _proxy_cooldown_until[stale]
        if _proxy_pool:
            log.info("Loaded %d proxies into outbound pool.", len(_proxy_pool))


def _failure_cooldown_secs() -> int:
    """Seconds a failed proxy is skipped; 0 disables cooldowns."""
    try:
        return max(0, int(os.environ.get("PROXY_FAIL_COOLDOWN_SECS", "60")))
    except ValueError:
        return 60


def report_proxy_failure(proxy_url: Optional[str]) -> None:
    """Mark a proxy unusable until the cooldown expires."""
    if not proxy_url:
        return
    cooldown = _failure_cooldown_secs()
    if cooldown <= 0:
        return
    with _proxy_lock:
        _proxy_cooldown_until[proxy_url] = time.monotonic() + cooldown


def report_proxy_success(proxy_url: Optional[str]) -> None:
    """Clear any cooldown after the proxy connected successfully."""
    if not proxy_url:
        return
    with _proxy_lock:
        _proxy_cooldown_until.pop(proxy_url, None)


def proxy_pool_size() -> int:
    load_proxy_list()
    with _proxy_lock:
        return len(_proxy_pool)


def get_next_outbound_proxy() -> Optional[Dict[str, str]]:
    global _proxy_index
    load_proxy_list()
    with _proxy_lock:
        if _proxy_pool:
            now = time.monotonic()
            cooldown_enabled = _failure_cooldown_secs() > 0
            chosen_idx = None
            fallback_idx = _proxy_index % len(_proxy_pool)
            fallback_until = float("inf")
            for offset in range(len(_proxy_pool)):
                idx = (_proxy_index + offset) % len(_proxy_pool)
                until = _proxy_cooldown_until.get(_proxy_pool[idx], 0.0)
                if not cooldown_enabled or until <= now:
                    chosen_idx = idx
                    break
                if until < fallback_until:
                    fallback_until = until
                    fallback_idx = idx
            if chosen_idx is None:
                # Every proxy is cooling down; use the one that recovers soonest.
                chosen_idx = fallback_idx
            _proxy_index = chosen_idx + 1
            proxy_url = _proxy_pool[chosen_idx]
            return {"http": proxy_url, "https": proxy_url}

    custom_proxy = os.environ.get("CUSTOM_OUTBOUND_PROXY", "").strip()
    if custom_proxy:
        return {"http": custom_proxy, "https": custom_proxy}

    if not Path("/.dockerenv").exists():
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(0.3)
                if s.connect_ex(("127.0.0.1", 40000)) == 0:
                    return {
                        "http": "socks5://127.0.0.1:40000",
                        "https": "socks5://127.0.0.1:40000",
                    }
        except Exception:
            pass

    log.warning(
        "No outbound proxy configured; upstream request will egress via the "
        "host IP directly. Set proxies.txt / PROXY_LIST / "
        "CUSTOM_OUTBOUND_PROXY, or REQUIRE_OUTBOUND_PROXY=1 to fail closed."
    )
    return None
