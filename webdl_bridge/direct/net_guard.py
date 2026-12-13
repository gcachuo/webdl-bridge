"""SSRF network guard for rotating public hostnames."""

import ipaddress
import re
import socket

PUBLIC_FQDN_RE = re.compile(
    r"^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+"
    r"(?:[a-z]{2,63}|xn--[a-z0-9-]{2,59})$"
)
RESERVED_TLDS = frozenset({
    "local", "localhost", "internal", "lan", "home",
    "arpa", "example", "invalid", "test",
})


def is_public_fqdn(host, excluded_hosts=()):
    """Pure syntactic validation of a public FQDN (no I/O, no IPs, no reserved TLDs)."""
    if not host or len(host) > 253 or not PUBLIC_FQDN_RE.match(host):
        return False
    if host.rsplit(".", 1)[-1] in RESERVED_TLDS:
        return False
    return host not in excluded_hosts


def is_public_host_dns(host, *, resolver=socket.getaddrinfo):
    """Fail-closed DNS check: True only if ALL resolved IPs are globally routable."""
    try:
        infos = resolver(host, 443, type=socket.SOCK_STREAM)
    except OSError:
        return False
    if not infos:
        return False
    for info in infos:
        try:
            ip = ipaddress.ip_address(info[4][0])
        except ValueError:
            return False
        eff = getattr(ip, "ipv4_mapped", None) or ip
        if not (
            eff.is_global
            and not (
                eff.is_private
                or eff.is_loopback
                or eff.is_link_local
                or eff.is_multicast
                or eff.is_reserved
                or eff.is_unspecified
            )
        ):
            return False
    return True
