"""Network URL checks shared by HTTP and browser collectors.

These checks block obvious SSRF targets before connecting. Deployments should
also deny private, link-local, and metadata ranges at the network egress layer
to cover DNS rebinding between validation and connection establishment.
"""

import asyncio
import ipaddress
import socket
import time
from urllib.parse import urlsplit

_DNS_CACHE_TTL_SECONDS = 30.0
_dns_cache: dict[str, tuple[float, tuple[str, ...]]] = {}


async def is_safe_public_http_url(raw_url: str) -> bool:
    """Return true only for HTTP(S) URLs resolving exclusively to public IPs."""
    if not raw_url or len(raw_url) > 4096 or any(ch.isspace() for ch in raw_url):
        return False
    try:
        parsed = urlsplit(raw_url)
        hostname = (parsed.hostname or "").rstrip(".").lower()
        port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
    except ValueError:
        return False

    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not hostname
        or parsed.username is not None
        or parsed.password is not None
        or not 1 <= port <= 65535
        or hostname == "localhost"
        or hostname.endswith((".localhost", ".local", ".internal", ".test"))
    ):
        return False

    try:
        literal = ipaddress.ip_address(hostname)
    except ValueError:
        literal = None
    if literal is not None:
        return literal.is_global and not literal.is_multicast

    now = time.monotonic()
    cached = _dns_cache.get(hostname)
    if cached is not None and cached[0] > now:
        addresses = cached[1]
    else:
        try:
            infos = await asyncio.get_running_loop().getaddrinfo(
                hostname, port, type=socket.SOCK_STREAM
            )
        except (OSError, socket.gaierror):
            return False
        addresses = tuple({info[4][0].split("%", 1)[0] for info in infos})
        if not addresses:
            return False
        if len(_dns_cache) >= 2048:
            _dns_cache.clear()
        _dns_cache[hostname] = (now + _DNS_CACHE_TTL_SECONDS, addresses)

    try:
        return all(
            (ip := ipaddress.ip_address(address)).is_global and not ip.is_multicast
            for address in addresses
        )
    except ValueError:
        return False
