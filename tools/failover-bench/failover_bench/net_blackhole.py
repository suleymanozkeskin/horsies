"""Silent IPv4 packet-drop controller for the primary network-holder namespace.

Installs drop rules on INPUT and OUTPUT in the current Linux network namespace so
every IPv4 packet (including TCP SYN, data, FIN, and RST) is dropped silently while
Ethernet ARP still answers. Uses ``nft`` or ``iptables`` when installed, and talks
directly to the Linux kernel ``nf_tables`` netlink interface (``AF_NETLINK``,
``NETLINK_NETFILTER``) when neither binary is present.
"""

from __future__ import annotations

import argparse
import errno
import shutil
import socket
import struct
import subprocess
import sys
from dataclasses import dataclass
from typing import Final

TABLE_NAME: Final[str] = 'horsies_failover_drop'
CHAIN_IN: Final[str] = 'input'
CHAIN_OUT: Final[str] = 'output'
PG_PORT: Final[int] = 5432

# Linux netlink and nf_tables UAPI constants (linux/netlink.h, linux/netfilter/nf_tables.h).
AF_NETLINK: Final[int] = 16
NETLINK_NETFILTER: Final[int] = 12
NLMSG_ERROR: Final[int] = 2
NLMSG_DONE: Final[int] = 3
NLM_F_REQUEST: Final[int] = 0x0001
NLM_F_ACK: Final[int] = 0x0004
NLM_F_CREATE: Final[int] = 0x0400
NLA_F_NESTED: Final[int] = 0x8000

NFNETLINK_V0: Final[int] = 0
NFNL_SUBSYS_NONE: Final[int] = 0
NFNL_SUBSYS_NFTABLES: Final[int] = 10
NFNL_MSG_BATCH_BEGIN: Final[int] = 0x10
NFNL_MSG_BATCH_END: Final[int] = 0x11

NFPROTO_UNSPEC: Final[int] = 0
NFPROTO_IPV4: Final[int] = 2
NF_DROP: Final[int] = 0
NF_INET_LOCAL_IN: Final[int] = 1
NF_INET_LOCAL_OUT: Final[int] = 3

NFT_MSG_NEWTABLE: Final[int] = 0
NFT_MSG_GETTABLE: Final[int] = 1
NFT_MSG_DELTABLE: Final[int] = 2
NFT_MSG_NEWCHAIN: Final[int] = 3

NFTA_TABLE_NAME: Final[int] = 1
NFTA_TABLE_FLAGS: Final[int] = 2

NFTA_CHAIN_TABLE: Final[int] = 1
NFTA_CHAIN_NAME: Final[int] = 3
NFTA_CHAIN_HOOK: Final[int] = 4
NFTA_CHAIN_POLICY: Final[int] = 5
NFTA_CHAIN_TYPE: Final[int] = 7

NFTA_HOOK_HOOKNUM: Final[int] = 1
NFTA_HOOK_PRIORITY: Final[int] = 2

NETLINK_RECV_BUF_BYTES: Final[int] = 65536
NETLINK_TIMEOUT_S: Final[float] = 5.0
CLI_TIMEOUT_S: Final[float] = 10.0


@dataclass(frozen=True, slots=True)
class BlackholeOk:
    """Drop rules changed or verified cleanly."""

    backend: str
    active: bool


@dataclass(frozen=True, slots=True)
class BlackholeFailed:
    """Drop rule operation failed with its exact cause."""

    backend: str
    cause: str


type BlackholeOutcome = BlackholeOk | BlackholeFailed


def _align4(length: int) -> int:
    return (length + 3) & ~3


def pack_nlattr(attr_type: int, payload: bytes, *, nested: bool = False) -> bytes:
    """Encode one 4-byte-aligned Linux ``nlattr`` header and payload. Pure."""
    nla_len = 4 + len(payload)
    wire_type = (attr_type | NLA_F_NESTED) if nested else attr_type
    pad = b'\x00' * (_align4(nla_len) - nla_len)
    return struct.pack('=HH', nla_len, wire_type) + payload + pad


def pack_nlattr_str(attr_type: int, text: str) -> bytes:
    """Encode a NUL-terminated ASCII netlink string attribute. Pure."""
    return pack_nlattr(attr_type, text.encode('ascii') + b'\x00')


def pack_nlattr_be32(attr_type: int, value: int) -> bytes:
    """Encode a big-endian unsigned 32-bit integer netlink attribute. Pure."""
    return pack_nlattr(attr_type, struct.pack('!I', value))


def pack_nlattr_be32_signed(attr_type: int, value: int) -> bytes:
    """Encode a big-endian signed 32-bit integer netlink attribute. Pure."""
    return pack_nlattr(attr_type, struct.pack('!i', value))


def pack_nf_msg(
    subsys: int,
    msg_type: int,
    flags: int,
    seq: int,
    *,
    family: int,
    res_id: int,
    attrs: bytes,
) -> bytes:
    """Encode one ``nlmsghdr + nfgenmsg + attrs`` netlink message. Pure."""
    nfgen = struct.pack('!BBH', family, NFNETLINK_V0, res_id)
    body = nfgen + attrs
    nlmsg_len = 16 + len(body)
    wire_type = (subsys << 8) | msg_type
    hdr = struct.pack('=IHHII', nlmsg_len, wire_type, flags, seq, 0)
    return hdr + body


def build_nft_cut_batch(table_name: str = TABLE_NAME) -> tuple[bytes, tuple[int, ...]]:
    """Build one ``nf_tables`` batch creating IPv4 INPUT and OUTPUT DROP chains. Pure."""
    begin = pack_nf_msg(
        NFNL_SUBSYS_NONE,
        NFNL_MSG_BATCH_BEGIN,
        NLM_F_REQUEST | NLM_F_ACK,
        1,
        family=NFPROTO_UNSPEC,
        res_id=NFNL_SUBSYS_NFTABLES,
        attrs=b'',
    )
    new_table = pack_nf_msg(
        NFNL_SUBSYS_NFTABLES,
        NFT_MSG_NEWTABLE,
        NLM_F_REQUEST | NLM_F_ACK | NLM_F_CREATE,
        2,
        family=NFPROTO_IPV4,
        res_id=0,
        attrs=pack_nlattr_str(NFTA_TABLE_NAME, table_name) + pack_nlattr_be32(NFTA_TABLE_FLAGS, 0),
    )
    in_hook = pack_nlattr(
        NFTA_CHAIN_HOOK,
        pack_nlattr_be32(NFTA_HOOK_HOOKNUM, NF_INET_LOCAL_IN) + pack_nlattr_be32_signed(NFTA_HOOK_PRIORITY, 0),
        nested=True,
    )
    in_chain = pack_nf_msg(
        NFNL_SUBSYS_NFTABLES,
        NFT_MSG_NEWCHAIN,
        NLM_F_REQUEST | NLM_F_ACK | NLM_F_CREATE,
        3,
        family=NFPROTO_IPV4,
        res_id=0,
        attrs=(
            pack_nlattr_str(NFTA_CHAIN_TABLE, table_name)
            + pack_nlattr_str(NFTA_CHAIN_NAME, CHAIN_IN)
            + in_hook
            + pack_nlattr_be32(NFTA_CHAIN_POLICY, NF_DROP)
            + pack_nlattr_str(NFTA_CHAIN_TYPE, 'filter')
        ),
    )
    out_hook = pack_nlattr(
        NFTA_CHAIN_HOOK,
        pack_nlattr_be32(NFTA_HOOK_HOOKNUM, NF_INET_LOCAL_OUT) + pack_nlattr_be32_signed(NFTA_HOOK_PRIORITY, 0),
        nested=True,
    )
    out_chain = pack_nf_msg(
        NFNL_SUBSYS_NFTABLES,
        NFT_MSG_NEWCHAIN,
        NLM_F_REQUEST | NLM_F_ACK | NLM_F_CREATE,
        4,
        family=NFPROTO_IPV4,
        res_id=0,
        attrs=(
            pack_nlattr_str(NFTA_CHAIN_TABLE, table_name)
            + pack_nlattr_str(NFTA_CHAIN_NAME, CHAIN_OUT)
            + out_hook
            + pack_nlattr_be32(NFTA_CHAIN_POLICY, NF_DROP)
            + pack_nlattr_str(NFTA_CHAIN_TYPE, 'filter')
        ),
    )
    end = pack_nf_msg(
        NFNL_SUBSYS_NONE,
        NFNL_MSG_BATCH_END,
        NLM_F_REQUEST | NLM_F_ACK,
        5,
        family=NFPROTO_UNSPEC,
        res_id=NFNL_SUBSYS_NFTABLES,
        attrs=b'',
    )
    return begin + new_table + in_chain + out_chain + end, (1, 2, 3, 4, 5)


def build_nft_restore_batch(table_name: str = TABLE_NAME) -> tuple[bytes, tuple[int, ...]]:
    """Build one ``nf_tables`` batch deleting the IPv4 drop table. Pure."""
    begin = pack_nf_msg(
        NFNL_SUBSYS_NONE,
        NFNL_MSG_BATCH_BEGIN,
        NLM_F_REQUEST | NLM_F_ACK,
        1,
        family=NFPROTO_UNSPEC,
        res_id=NFNL_SUBSYS_NFTABLES,
        attrs=b'',
    )
    del_table = pack_nf_msg(
        NFNL_SUBSYS_NFTABLES,
        NFT_MSG_DELTABLE,
        NLM_F_REQUEST | NLM_F_ACK,
        2,
        family=NFPROTO_IPV4,
        res_id=0,
        attrs=pack_nlattr_str(NFTA_TABLE_NAME, table_name),
    )
    end = pack_nf_msg(
        NFNL_SUBSYS_NONE,
        NFNL_MSG_BATCH_END,
        NLM_F_REQUEST | NLM_F_ACK,
        3,
        family=NFPROTO_UNSPEC,
        res_id=NFNL_SUBSYS_NFTABLES,
        attrs=b'',
    )
    return begin + del_table + end, (1, 2, 3)


def build_nft_get_table(table_name: str = TABLE_NAME, seq: int = 10) -> bytes:
    """Build an ``NFT_MSG_GETTABLE`` probe message. Pure."""
    return pack_nf_msg(
        NFNL_SUBSYS_NFTABLES,
        NFT_MSG_GETTABLE,
        NLM_F_REQUEST | NLM_F_ACK,
        seq,
        family=NFPROTO_IPV4,
        res_id=0,
        attrs=pack_nlattr_str(NFTA_TABLE_NAME, table_name),
    )


def parse_netlink_messages(raw: bytes) -> list[tuple[int, int, int, bytes]]:
    """Decode concatenated netlink messages into ``(msg_type, flags, seq, payload)``. Pure."""
    messages: list[tuple[int, int, int, bytes]] = []
    offset = 0
    total = len(raw)
    while offset + 16 <= total:
        nlmsg_len, msg_type, flags, seq, _pid = struct.unpack_from('=IHHII', raw, offset)
        if nlmsg_len < 16 or offset + nlmsg_len > total:
            raise ValueError(f'malformed netlink message length {nlmsg_len} at offset {offset}')
        messages.append((msg_type, flags, seq, raw[offset + 16 : offset + nlmsg_len]))
        offset += _align4(nlmsg_len)
    return messages


def _netlink_send_and_ack(payload: bytes, expected_seqs: tuple[int, ...]) -> dict[int, int]:
    """Send a netlink batch and return ``{seq: errno_negated}`` for all acked sequences."""
    with socket.socket(AF_NETLINK, socket.SOCK_RAW, NETLINK_NETFILTER) as sock:
        sock.settimeout(NETLINK_TIMEOUT_S)
        sock.bind((0, 0))
        sock.sendall(payload)
        acks: dict[int, int] = {}
        wanted = set(expected_seqs)
        # Bound reads so a broken kernel response cannot loop forever.
        for _ in range(len(expected_seqs) * 4 + 8):
            if wanted.issubset(acks):
                return acks
            chunk = sock.recv(NETLINK_RECV_BUF_BYTES)
            for msg_type, _flags, seq, body in parse_netlink_messages(chunk):
                if msg_type == NLMSG_ERROR and len(body) >= 4:
                    (err_code,) = struct.unpack_from('=i', body, 0)
                    acks[seq] = err_code
        raise TimeoutError(f'missing netlink acks: {sorted(wanted - set(acks))}')


def _netlink_table_exists(table_name: str = TABLE_NAME) -> bool:
    """Return True iff the IPv4 drop table exists in ``nf_tables``."""
    req = build_nft_get_table(table_name, seq=10)
    with socket.socket(AF_NETLINK, socket.SOCK_RAW, NETLINK_NETFILTER) as sock:
        sock.settimeout(NETLINK_TIMEOUT_S)
        sock.bind((0, 0))
        sock.sendall(req)
        found = False
        for _ in range(8):
            chunk = sock.recv(NETLINK_RECV_BUF_BYTES)
            for msg_type, _flags, _seq, body in parse_netlink_messages(chunk):
                if msg_type == ((NFNL_SUBSYS_NFTABLES << 8) | NFT_MSG_NEWTABLE):
                    found = True
                elif msg_type == NLMSG_ERROR and len(body) >= 4:
                    (err_code,) = struct.unpack_from('=i', body, 0)
                    if err_code == 0:
                        return found
                    if -err_code == errno.ENOENT:
                        return False
                    raise OSError(-err_code, f'NFT_MSG_GETTABLE failed: errno={-err_code}')
        return found


def _apply_via_netlink(action: str) -> BlackholeOutcome:
    backend = 'netlink-nftables'
    try:
        if action == 'cut':
            batch, seqs = build_nft_cut_batch(TABLE_NAME)
            acks = _netlink_send_and_ack(batch, seqs)
            bad = {s: -code for s, code in acks.items() if code != 0}
            if bad:
                return BlackholeFailed(backend=backend, cause=f'netlink batch errors: {bad}')
            active = _netlink_table_exists(TABLE_NAME)
            if not active:
                return BlackholeFailed(backend=backend, cause='drop table missing after batch ack')
            return BlackholeOk(backend=backend, active=True)
        if action == 'restore':
            if not _netlink_table_exists(TABLE_NAME):
                return BlackholeOk(backend=backend, active=False)
            batch, seqs = build_nft_restore_batch(TABLE_NAME)
            acks = _netlink_send_and_ack(batch, seqs)
            bad = {s: -code for s, code in acks.items() if code != 0 and -code != errno.ENOENT}
            if bad:
                return BlackholeFailed(backend=backend, cause=f'netlink restore errors: {bad}')
            return BlackholeOk(backend=backend, active=_netlink_table_exists(TABLE_NAME))
        return BlackholeOk(backend=backend, active=_netlink_table_exists(TABLE_NAME))
    except (OSError, ValueError, TimeoutError) as exc:
        return BlackholeFailed(backend=backend, cause=f'{type(exc).__name__}: {exc}')


def _run_cmd(args: list[str], *, input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        args,
        input=input_text,
        capture_output=True,
        text=True,
        timeout=CLI_TIMEOUT_S,
        check=False,
    )


def _apply_via_nft(action: str) -> BlackholeOutcome:
    backend = 'nft'
    if action == 'cut':
        script = (
            f'add table ip {TABLE_NAME}\n'
            f'add chain ip {TABLE_NAME} {CHAIN_IN} {{ type filter hook input priority 0; policy drop; }}\n'
            f'add chain ip {TABLE_NAME} {CHAIN_OUT} {{ type filter hook output priority 0; policy drop; }}\n'
        )
        done = _run_cmd(['nft', '-f', '-'], input_text=script)
        if done.returncode != 0:
            return BlackholeFailed(backend=backend, cause=done.stderr.strip() or f'rc={done.returncode}')
        check = _run_cmd(['nft', 'list', 'table', 'ip', TABLE_NAME])
        if check.returncode != 0:
            return BlackholeFailed(backend=backend, cause='table verification failed')
        return BlackholeOk(backend=backend, active=True)
    if action == 'restore':
        check = _run_cmd(['nft', 'list', 'table', 'ip', TABLE_NAME])
        if check.returncode != 0:
            return BlackholeOk(backend=backend, active=False)
        done = _run_cmd(['nft', 'delete', 'table', 'ip', TABLE_NAME])
        if done.returncode != 0:
            return BlackholeFailed(backend=backend, cause=done.stderr.strip() or f'rc={done.returncode}')
        return BlackholeOk(backend=backend, active=False)
    check = _run_cmd(['nft', 'list', 'table', 'ip', TABLE_NAME])
    return BlackholeOk(backend=backend, active=check.returncode == 0)


def _apply_via_iptables(action: str) -> BlackholeOutcome:
    backend = 'iptables'
    in_rule = ['-p', 'tcp', '--dport', str(PG_PORT), '-j', 'DROP']
    out_rule = ['-p', 'tcp', '--sport', str(PG_PORT), '-j', 'DROP']
    if action == 'cut':
        for chain, rule in (('INPUT', in_rule), ('OUTPUT', out_rule)):
            present = _run_cmd(['iptables', '-C', chain, *rule])
            if present.returncode != 0:
                added = _run_cmd(['iptables', '-I', chain, '1', *rule])
                if added.returncode != 0:
                    return BlackholeFailed(backend=backend, cause=added.stderr.strip() or f'rc={added.returncode}')
        return BlackholeOk(backend=backend, active=True)
    if action == 'restore':
        for chain, rule in (('INPUT', in_rule), ('OUTPUT', out_rule)):
            for _ in range(8):
                if _run_cmd(['iptables', '-C', chain, *rule]).returncode != 0:
                    break
                _ = _run_cmd(['iptables', '-D', chain, *rule])
        return BlackholeOk(backend=backend, active=False)
    in_ok = _run_cmd(['iptables', '-C', 'INPUT', *in_rule]).returncode == 0
    out_ok = _run_cmd(['iptables', '-C', 'OUTPUT', *out_rule]).returncode == 0
    return BlackholeOk(backend=backend, active=in_ok and out_ok)


def apply_blackhole(action: str) -> BlackholeOutcome:
    """Apply ``cut``, ``restore``, or ``status`` in the active network namespace."""
    if action not in ('cut', 'restore', 'status'):
        return BlackholeFailed(backend='none', cause=f'unknown action: {action!r}')
    if shutil.which('nft') is not None:
        outcome = _apply_via_nft(action)
        if isinstance(outcome, BlackholeOk):
            return outcome
    if shutil.which('iptables') is not None:
        outcome = _apply_via_iptables(action)
        if isinstance(outcome, BlackholeOk):
            return outcome
    return _apply_via_netlink(action)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Control IPv4 silent drop rules in the current netns.')
    parser.add_argument('action', choices=('cut', 'restore', 'status'))
    args = parser.parse_args(argv)
    outcome = apply_blackhole(args.action)
    match outcome:
        case BlackholeOk(backend=backend, active=active):
            print(f'{{"ok": true, "backend": "{backend}", "active": {str(active).lower()}}}')
            return 0
        case BlackholeFailed(backend=backend, cause=cause):
            print(f'{{"ok": false, "backend": "{backend}", "cause": {cause!r}}}', file=sys.stderr)
            return 1


if __name__ == '__main__':
    sys.exit(main())
