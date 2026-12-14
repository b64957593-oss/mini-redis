"""Mini Redis: a small Redis-compatible key-value server.

It speaks RESP2 over TCP, so redis-cli and ordinary Redis client libraries can
talk to it. It supports strings, lists, hashes and sets, key expiry (lazy and
active), pipelining, and JSON snapshot persistence.
"""

import argparse
import asyncio
import fnmatch
import itertools
import json
import os
import random
import re
import time
from collections import deque

VERSION = "0.1.0"
CRLF = b"\r\n"
INT_RE = re.compile(rb"-?\d+\Z")
INT_MIN, INT_MAX = -(2**63), 2**63 - 1
MAX_BULK = 512 * 1024 * 1024
MAX_ARGS = 1024 * 1024


class RespError(Exception):
    """Raised by a command to send an error reply to the client."""


class ProtocolError(Exception):
    """The client sent bytes that are not valid RESP."""


class Simple(str):
    """A RESP simple string reply, such as +OK or +PONG."""


OK = Simple("OK")


def wrongtype():
    return RespError("WRONGTYPE Operation against a key holding the wrong kind of value")


def syntax_error():
    return RespError("ERR syntax error")


def to_int(raw):
    if not INT_RE.match(raw):
        raise RespError("ERR value is not an integer or out of range")
    n = int(raw)
    if not INT_MIN <= n <= INT_MAX:
        raise RespError("ERR value is not an integer or out of range")
    return n


def now_ms():
    return int(time.time() * 1000)


# --------------------------------------------------------------------------- #
# RESP encoding / decoding
# --------------------------------------------------------------------------- #

def encode(value):
    """Turn a Python reply value into RESP2 bytes."""
    if value is None:
        return b"$-1\r\n"
    if isinstance(value, RespError):
        msg = str(value).replace("\r", " ").replace("\n", " ")
        return b"-" + msg.encode("utf-8", "replace") + CRLF
    if isinstance(value, Simple):
        return b"+" + value.encode() + CRLF
    if isinstance(value, int):
        return b":%d\r\n" % value
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, bytes):
        return b"$%d\r\n" % len(value) + value + CRLF
    if isinstance(value, (list, tuple)):
        return b"*%d\r\n" % len(value) + b"".join(encode(v) for v in value)
    raise TypeError(f"cannot encode {type(value).__name__}")


def _header_int(line, prefix):
    body = line[1:].rstrip(b"\r\n")
    if line[:1] != prefix or not INT_RE.match(body):
        raise ProtocolError(f"expected '{prefix.decode()}<number>'")
    return int(body)


async def read_command(reader):
    """Read one command. Returns a list of bytes, or None when the client hung up.

    Accepts RESP arrays of bulk strings (what clients send) and inline
    commands (what you type into telnet).
    """
    line = await reader.readline()
    if not line or not line.endswith(b"\n"):
        return None
    if line.startswith(b"*"):
        count = _header_int(line, b"*")
        if count > MAX_ARGS:
            raise ProtocolError("too many arguments")
        args = []
        for _ in range(max(count, 0)):
            size = _header_int(await reader.readline(), b"$")
            if not 0 <= size <= MAX_BULK:
                raise ProtocolError("invalid bulk length")
            data = await reader.readexactly(size + 2)
            if data[-2:] != CRLF:
                raise ProtocolError("bulk string not terminated by CRLF")
            args.append(data[:-2])
        return args
    return line.split()


# --------------------------------------------------------------------------- #
# Storage
# --------------------------------------------------------------------------- #

TYPE_NAMES = {bytes: "string", deque: "list", dict: "hash", set: "set"}


class Store:
    """The keyspace: values plus absolute expiry deadlines in milliseconds."""

    def __init__(self):
        self.data = {}
        self.expires = {}
        self.changes = 0

    def _alive(self, key):
        deadline = self.expires.get(key)
        if deadline is not None and deadline <= now_ms():
            self.data.pop(key, None)
            del self.expires[key]
            self.changes += 1
            return False
        return key in self.data

    def get(self, key, kind=None):
        """The value at key, or None. Raises WRONGTYPE if it is not `kind`."""
        if not self._alive(key):
            return None
        value = self.data[key]
        if kind is not None and type(value) is not kind:
            raise wrongtype()
        return value

    def get_or_create(self, key, kind):
        value = self.get(key, kind)
        if value is None:
            value = self.data[key] = kind()
        return value

    def put(self, key, value, keep_ttl=False):
        self.data[key] = value
        if not keep_ttl:
            self.expires.pop(key, None)
        self.changes += 1

    def delete(self, key):
        if not self._alive(key):
            return False
        del self.data[key]
        self.expires.pop(key, None)
        self.changes += 1
        return True

    def drop_if_empty(self, key):
        """Redis never keeps empty lists, hashes or sets around."""
        if key in self.data and len(self.data[key]) == 0:
            self.delete(key)

    def keys(self):
        return [k for k in list(self.data) if self._alive(k)]

    def clear(self):
        self.data.clear()
        self.expires.clear()
        self.changes += 1

    def sweep(self, sample=20):
        """Active expiry, the way Redis does it: test random keys that have a
        TTL, and keep going while more than a quarter of them had expired."""
        while self.expires:
            keys = random.sample(list(self.expires), min(sample, len(self.expires)))
            expired = sum(1 for k in keys if not self._alive(k))
            if expired <= len(keys) // 4:
                break

    # -- persistence -------------------------------------------------------- #

    def dump(self, path):
        """Write a snapshot atomically (temp file, then rename)."""
        s = lambda b: b.decode("latin-1")  # lossless bytes <-> str
        records = []
        for key in self.keys():
            value = self.data[key]
            kind = TYPE_NAMES[type(value)]
            if kind == "string":
                out = s(value)
            elif kind == "hash":
                out = {s(f): s(v) for f, v in value.items()}
            else:
                out = [s(v) for v in value]
            records.append({"key": s(key), "type": kind, "value": out,
                            "expires_at": self.expires.get(key)})
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"format": "mini-redis-1", "keys": records}, f)
        os.replace(tmp, path)
        self.changes = 0
        return len(records)

    def load(self, path):
        b = lambda s: s.encode("latin-1")
        with open(path, encoding="utf-8") as f:
            snapshot = json.load(f)
        now = now_ms()
        for rec in snapshot["keys"]:
            deadline = rec.get("expires_at")
            if deadline is not None and deadline <= now:
                continue
            kind, raw = rec["type"], rec["value"]
            if kind == "string":
                value = b(raw)
            elif kind == "list":
                value = deque(b(v) for v in raw)
            elif kind == "hash":
                value = {b(f): b(v) for f, v in raw.items()}
            elif kind == "set":
                value = {b(v) for v in raw}
            else:
                continue
            key = b(rec["key"])
            self.data[key] = value
            if deadline is not None:
                self.expires[key] = deadline
        self.changes = 0
        return len(self.data)


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #

COMMANDS = {}


def command(name, arity):
    """Register a command. Arity counts the command name, as in Redis:
    a positive number means exactly that many, negative means at least."""
    def register(fn):
        COMMANDS[name] = (fn, arity)
        return fn
    return register


# -- connection & server ------------------------------------------------------

@command("PING", -1)
def cmd_ping(srv, args):
    if len(args) > 1:
        raise RespError("ERR wrong number of arguments for 'ping' command")
    return args[0] if args else Simple("PONG")


@command("ECHO", 2)
def cmd_echo(srv, args):
    return args[0]


@command("SELECT", 2)
def cmd_select(srv, args):
    if to_int(args[0]) != 0:
        raise RespError("ERR DB index is out of range")
    return OK


@command("COMMAND", -1)
def cmd_command(srv, args):
    return []  # redis-cli asks for command docs on connect; an empty list is fine


@command("CLIENT", -2)
def cmd_client(srv, args):
    return OK


@command("CONFIG", -2)
def cmd_config(srv, args):
    return []


@command("DBSIZE", 1)
def cmd_dbsize(srv, args):
    return len(srv.db.keys())


@command("FLUSHDB", -1)
def cmd_flushdb(srv, args):
    srv.db.clear()
    return OK


COMMANDS["FLUSHALL"] = COMMANDS["FLUSHDB"]


@command("SAVE", 1)
def cmd_save(srv, args):
    srv.save()
    return OK


COMMANDS["BGSAVE"] = COMMANDS["SAVE"]


@command("SHUTDOWN", -1)
def cmd_shutdown(srv, args):
    srv.stopping.set()
    return OK


@command("INFO", -1)
def cmd_info(srv, args):
    db = srv.db
    keys = db.keys()
    lines = [
        "# Server",
        f"mini_redis_version:{VERSION}",
        f"uptime_in_seconds:{int(time.time() - srv.started)}",
        f"connected_clients:{srv.clients}",
        f"total_commands_processed:{srv.commands_processed}",
        "",
        "# Persistence",
        f"snapshot_file:{srv.path or '(disabled)'}",
        f"changes_since_last_save:{db.changes}",
        "",
        "# Keyspace",
        f"db0:keys={len(keys)},expires={len(db.expires)}",
    ]
    return "\r\n".join(lines) + "\r\n"


# -- keys ---------------------------------------------------------------------

@command("DEL", -2)
def cmd_del(srv, args):
    return sum(srv.db.delete(k) for k in args)


COMMANDS["UNLINK"] = COMMANDS["DEL"]


@command("EXISTS", -2)
def cmd_exists(srv, args):
    return sum(srv.db.get(k) is not None for k in args)


@command("TYPE", 2)
def cmd_type(srv, args):
    value = srv.db.get(args[0])
    return Simple("none" if value is None else TYPE_NAMES[type(value)])


@command("KEYS", 2)
def cmd_keys(srv, args):
    pattern = args[0].decode("latin-1")
    return [k for k in srv.db.keys() if fnmatch.fnmatchcase(k.decode("latin-1"), pattern)]


@command("RENAME", 3)
def cmd_rename(srv, args):
    db, src, dst = srv.db, args[0], args[1]
    value = db.get(src)
    if value is None:
        raise RespError("ERR no such key")
    deadline = db.expires.get(src)
    db.delete(src)
    db.put(dst, value)
    if deadline is not None:
        db.expires[dst] = deadline
    return OK


def _set_deadline(db, key, deadline):
    if db.get(key) is None:
        return 0
    if deadline <= now_ms():
        db.delete(key)
    else:
        db.expires[key] = deadline
        db.changes += 1
    return 1


@command("EXPIRE", 3)
def cmd_expire(srv, args):
    return _set_deadline(srv.db, args[0], now_ms() + to_int(args[1]) * 1000)


@command("PEXPIRE", 3)
def cmd_pexpire(srv, args):
    return _set_deadline(srv.db, args[0], now_ms() + to_int(args[1]))


@command("EXPIREAT", 3)
def cmd_expireat(srv, args):
    return _set_deadline(srv.db, args[0], to_int(args[1]) * 1000)


def _ttl_ms(db, key):
    if db.get(key) is None:
        return -2
    deadline = db.expires.get(key)
    return -1 if deadline is None else max(deadline - now_ms(), 0)


@command("TTL", 2)
def cmd_ttl(srv, args):
    ms = _ttl_ms(srv.db, args[0])
    return ms if ms < 0 else (ms + 500) // 1000


@command("PTTL", 2)
def cmd_pttl(srv, args):
    return _ttl_ms(srv.db, args[0])


@command("PERSIST", 2)
def cmd_persist(srv, args):
    db, key = srv.db, args[0]
    if db.get(key) is None or key not in db.expires:
        return 0
    del db.expires[key]
    db.changes += 1
    return 1


# -- strings ------------------------------------------------------------------

@command("GET", 2)
def cmd_get(srv, args):
    return srv.db.get(args[0], bytes)


@command("SET", -3)
def cmd_set(srv, args):
    db, key, value, opts = srv.db, args[0], args[1], args[2:]
    deadline = None
    nx = xx = keep_ttl = want_old = False
    i = 0
    while i < len(opts):
        opt = opts[i].upper()
        if opt in (b"EX", b"PX", b"EXAT", b"PXAT") and i + 1 < len(opts) and deadline is None:
            n = to_int(opts[i + 1])
            if n <= 0:
                raise RespError("ERR invalid expire time in 'set' command")
            deadline = {b"EX": now_ms() + n * 1000, b"PX": now_ms() + n,
                        b"EXAT": n * 1000, b"PXAT": n}[opt]
            i += 2
            continue
        if opt == b"NX" and not xx:
            nx = True
        elif opt == b"XX" and not nx:
            xx = True
        elif opt == b"KEEPTTL":
            keep_ttl = True
        elif opt == b"GET":
            want_old = True
        else:
            raise syntax_error()
        i += 1
    if keep_ttl and deadline is not None:
        raise syntax_error()

    old = db.get(key, bytes) if want_old else None
    exists = db.get(key) is not None
    if (nx and exists) or (xx and not exists):
        return old
    db.put(key, value, keep_ttl=keep_ttl)
    if deadline is not None:
        db.expires[key] = deadline
    return old if want_old else OK


@command("SETNX", 3)
def cmd_setnx(srv, args):
    if srv.db.get(args[0]) is not None:
        return 0
    srv.db.put(args[0], args[1])
    return 1


@command("GETDEL", 2)
def cmd_getdel(srv, args):
    value = srv.db.get(args[0], bytes)
    if value is not None:
        srv.db.delete(args[0])
    return value


@command("MGET", -2)
def cmd_mget(srv, args):
    out = []
    for key in args:
        value = srv.db.get(key)
        out.append(value if type(value) is bytes else None)
    return out


@command("MSET", -3)
def cmd_mset(srv, args):
    if len(args) % 2:
        raise RespError("ERR wrong number of arguments for 'mset' command")
    for key, value in zip(args[::2], args[1::2]):
        srv.db.put(key, value)
    return OK


def _incr(db, key, delta):
    current = db.get(key, bytes)
    n = (0 if current is None else to_int(current)) + delta
    if not INT_MIN <= n <= INT_MAX:
        raise RespError("ERR increment or decrement would overflow")
    db.put(key, b"%d" % n, keep_ttl=True)
    return n


@command("INCR", 2)
def cmd_incr(srv, args):
    return _incr(srv.db, args[0], 1)


@command("DECR", 2)
def cmd_decr(srv, args):
    return _incr(srv.db, args[0], -1)


@command("INCRBY", 3)
def cmd_incrby(srv, args):
    return _incr(srv.db, args[0], to_int(args[1]))


@command("DECRBY", 3)
def cmd_decrby(srv, args):
    return _incr(srv.db, args[0], -to_int(args[1]))


@command("APPEND", 3)
def cmd_append(srv, args):
    value = (srv.db.get(args[0], bytes) or b"") + args[1]
    srv.db.put(args[0], value, keep_ttl=True)
    return len(value)


@command("STRLEN", 2)
def cmd_strlen(srv, args):
    return len(srv.db.get(args[0], bytes) or b"")


# -- lists --------------------------------------------------------------------

def _push(srv, args, left):
    lst = srv.db.get_or_create(args[0], deque)
    for value in args[1:]:
        (lst.appendleft if left else lst.append)(value)
    srv.db.changes += 1
    return len(lst)


@command("LPUSH", -3)
def cmd_lpush(srv, args):
    return _push(srv, args, left=True)


@command("RPUSH", -3)
def cmd_rpush(srv, args):
    return _push(srv, args, left=False)


def _pop(srv, args, left):
    if len(args) > 2:
        raise syntax_error()
    count = None
    if len(args) == 2:
        count = to_int(args[1])
        if count < 0:
            raise RespError("ERR value is out of range, must be positive")
    lst = srv.db.get(args[0], deque)
    if lst is None:
        return None
    take = 1 if count is None else min(count, len(lst))
    items = [lst.popleft() if left else lst.pop() for _ in range(take)]
    srv.db.changes += 1
    srv.db.drop_if_empty(args[0])
    return items[0] if count is None else items


@command("LPOP", -2)
def cmd_lpop(srv, args):
    return _pop(srv, args, left=True)


@command("RPOP", -2)
def cmd_rpop(srv, args):
    return _pop(srv, args, left=False)


@command("LLEN", 2)
def cmd_llen(srv, args):
    return len(srv.db.get(args[0], deque) or ())


@command("LRANGE", 4)
def cmd_lrange(srv, args):
    lst = srv.db.get(args[0], deque)
    start, stop = to_int(args[1]), to_int(args[2])
    if lst is None:
        return []
    n = len(lst)
    if start < 0:
        start = max(n + start, 0)
    if stop < 0:
        stop += n
    stop = min(stop, n - 1)
    if start > stop:
        return []
    return list(itertools.islice(lst, start, stop + 1))


@command("LINDEX", 3)
def cmd_lindex(srv, args):
    lst = srv.db.get(args[0], deque)
    index = to_int(args[1])
    if lst is None:
        return None
    if index < 0:
        index += len(lst)
    return lst[index] if 0 <= index < len(lst) else None


# -- hashes -------------------------------------------------------------------

@command("HSET", -4)
def cmd_hset(srv, args):
    if len(args) % 2 == 0:
        raise RespError("ERR wrong number of arguments for 'hset' command")
    h = srv.db.get_or_create(args[0], dict)
    added = 0
    for field, value in zip(args[1::2], args[2::2]):
        added += field not in h
        h[field] = value
    srv.db.changes += 1
    return added


@command("HGET", 3)
def cmd_hget(srv, args):
    return (srv.db.get(args[0], dict) or {}).get(args[1])


@command("HMGET", -3)
def cmd_hmget(srv, args):
    h = srv.db.get(args[0], dict) or {}
    return [h.get(f) for f in args[1:]]


@command("HDEL", -3)
def cmd_hdel(srv, args):
    h = srv.db.get(args[0], dict)
    if h is None:
        return 0
    removed = sum(h.pop(f, None) is not None for f in args[1:])
    srv.db.changes += 1
    srv.db.drop_if_empty(args[0])
    return removed


@command("HGETALL", 2)
def cmd_hgetall(srv, args):
    h = srv.db.get(args[0], dict) or {}
    return [x for pair in h.items() for x in pair]


@command("HEXISTS", 3)
def cmd_hexists(srv, args):
    return int(args[1] in (srv.db.get(args[0], dict) or {}))


@command("HLEN", 2)
def cmd_hlen(srv, args):
    return len(srv.db.get(args[0], dict) or {})


@command("HKEYS", 2)
def cmd_hkeys(srv, args):
    return list(srv.db.get(args[0], dict) or {})


@command("HVALS", 2)
def cmd_hvals(srv, args):
    return list((srv.db.get(args[0], dict) or {}).values())


@command("HINCRBY", 4)
def cmd_hincrby(srv, args):
    h = srv.db.get_or_create(args[0], dict)
    current = h.get(args[1])
    try:
        n = (0 if current is None else to_int(current)) + to_int(args[2])
    except RespError:
        srv.db.drop_if_empty(args[0])
        raise RespError("ERR hash value is not an integer")
    if not INT_MIN <= n <= INT_MAX:
        raise RespError("ERR increment or decrement would overflow")
    h[args[1]] = b"%d" % n
    srv.db.changes += 1
    return n


# -- sets ---------------------------------------------------------------------

@command("SADD", -3)
def cmd_sadd(srv, args):
    s = srv.db.get_or_create(args[0], set)
    before = len(s)
    s.update(args[1:])
    srv.db.changes += 1
    return len(s) - before


@command("SREM", -3)
def cmd_srem(srv, args):
    s = srv.db.get(args[0], set)
    if s is None:
        return 0
    before = len(s)
    s.difference_update(args[1:])
    srv.db.changes += 1
    srv.db.drop_if_empty(args[0])
    return before - len(s)


@command("SMEMBERS", 2)
def cmd_smembers(srv, args):
    return sorted(srv.db.get(args[0], set) or ())


@command("SISMEMBER", 3)
def cmd_sismember(srv, args):
    return int(args[1] in (srv.db.get(args[0], set) or ()))


@command("SCARD", 2)
def cmd_scard(srv, args):
    return len(srv.db.get(args[0], set) or ())


def _sets(srv, keys):
    return [srv.db.get(k, set) or set() for k in keys]


@command("SINTER", -2)
def cmd_sinter(srv, args):
    return sorted(set.intersection(*_sets(srv, args)))


@command("SUNION", -2)
def cmd_sunion(srv, args):
    return sorted(set.union(*_sets(srv, args)))


@command("SDIFF", -2)
def cmd_sdiff(srv, args):
    first, *rest = _sets(srv, args)
    return sorted(first.difference(*rest))


# --------------------------------------------------------------------------- #
# Server
# --------------------------------------------------------------------------- #

class Server:
    def __init__(self, path=None, save_interval=60):
        self.db = Store()
        self.path = path
        self.save_interval = save_interval
        self.started = time.time()
        self.stopping = asyncio.Event()
        self.clients = 0
        self.commands_processed = 0
        if path and os.path.exists(path):
            count = self.db.load(path)
            print(f"Loaded {count} keys from {path}", flush=True)

    def save(self):
        if not self.path:
            raise RespError("ERR persistence is disabled (started with --dbfilename '')")
        try:
            return self.db.dump(self.path)
        except OSError as e:
            raise RespError(f"ERR could not save snapshot: {e}")

    def execute(self, args):
        name = args[0].decode("latin-1").upper()
        entry = COMMANDS.get(name)
        if entry is None:
            shown = name if len(name) <= 64 else name[:64] + "..."
            return RespError(f"ERR unknown command '{shown}'")
        fn, arity = entry
        if (arity > 0 and len(args) != arity) or (arity < 0 and len(args) < -arity):
            return RespError(f"ERR wrong number of arguments for '{name.lower()}' command")
        self.commands_processed += 1
        try:
            return fn(self, args[1:])
        except RespError as e:
            return e

    async def handle(self, reader, writer):
        self.clients += 1
        try:
            while True:
                try:
                    args = await read_command(reader)
                except (ProtocolError, ValueError) as e:
                    writer.write(encode(RespError(f"ERR Protocol error: {e}")))
                    break
                if args is None:
                    break
                if not args:
                    continue
                if args[0].upper() == b"QUIT":
                    writer.write(encode(OK))
                    break
                writer.write(encode(self.execute(args)))
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self.clients -= 1
            try:
                await writer.drain()
                writer.close()
                await writer.wait_closed()
            except (ConnectionError, OSError):
                pass

    async def housekeeping(self):
        """Expire keys in the background and snapshot periodically."""
        last_save = time.monotonic()
        while True:
            await asyncio.sleep(0.1)
            self.db.sweep()
            due = time.monotonic() - last_save >= self.save_interval
            if self.path and self.save_interval > 0 and self.db.changes and due:
                try:
                    self.save()
                except RespError as e:
                    print(e, flush=True)
                last_save = time.monotonic()


async def serve(host, port, path, save_interval):
    srv = Server(path, save_interval)
    listener = await asyncio.start_server(srv.handle, host, port)
    print(f"Mini Redis {VERSION} listening on {host}:{port}", flush=True)
    background = asyncio.create_task(srv.housekeeping())
    try:
        async with listener:
            await srv.stopping.wait()
    finally:
        background.cancel()
        if path:
            count = srv.db.dump(path)
            print(f"Saved {count} keys to {path}", flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Mini Redis server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("--dbfilename", default="dump.json",
                        help="snapshot file; pass '' to turn persistence off")
    parser.add_argument("--save-interval", type=float, default=60,
                        help="seconds between automatic snapshots (0 = only on exit)")
    a = parser.parse_args(argv)
    try:
        asyncio.run(serve(a.host, a.port, a.dbfilename or None, a.save_interval))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
