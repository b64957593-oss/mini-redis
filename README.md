# Mini Redis

A small Redis-compatible key-value server in pure Python (standard library only).
It speaks the real Redis wire protocol (RESP2), so `redis-cli`, `redis-py` and other
Redis clients can connect to it.

![A real session with the bundled client: strings with expiry, counters, lists, hashes, sets, a WRONGTYPE error and a key expiring](docs/screenshot.png)

## Features

- **RESP2 protocol** over TCP, with pipelining and inline (telnet-style) commands
- **asyncio** server: many clients at once, and every command runs atomically
- **Strings:** `GET SET SETNX GETDEL MGET MSET INCR DECR INCRBY DECRBY APPEND STRLEN`
  - `SET` options: `EX PX EXAT PXAT NX XX KEEPTTL GET`
- **Lists:** `LPUSH RPUSH LPOP RPOP LLEN LRANGE LINDEX`
- **Hashes:** `HSET HGET HMGET HDEL HGETALL HEXISTS HLEN HKEYS HVALS HINCRBY`
- **Sets:** `SADD SREM SMEMBERS SISMEMBER SCARD SINTER SUNION SDIFF`
- **Keys:** `DEL UNLINK EXISTS TYPE KEYS RENAME DBSIZE FLUSHDB`
- **Expiry:** `EXPIRE PEXPIRE EXPIREAT TTL PTTL PERSIST`. Keys expire two ways, like
  in Redis: lazily when you touch them, and through a background sweep that samples keys
  with a TTL every 100 ms.
- **Persistence:** JSON snapshots, written atomically on `SAVE`, on a timer, and on
  shutdown, then loaded at startup. Values are binary-safe.
- **Server:** `PING ECHO INFO SELECT 0 SHUTDOWN QUIT`
- Redis-style errors: `WRONGTYPE`, wrong arity, integer overflow, syntax errors

## Run it

Needs Python 3.10 or later. There is nothing to install.

```bash
python -m mini_redis                        # listens on 127.0.0.1:6379
python -m mini_redis --port 6380 --dbfilename data.json --save-interval 30
python -m mini_redis --dbfilename ""        # in-memory only, no snapshots
```

Talk to it with the bundled client, or with `redis-cli` if you have it:

```text
$ python -m mini_redis.client
127.0.0.1:6379> SET user:1 "Ada Lovelace" EX 60
OK
127.0.0.1:6379> TTL user:1
(integer) 60
127.0.0.1:6379> RPUSH queue job1 job2 job3
(integer) 3
127.0.0.1:6379> LRANGE queue 0 -1
1) "job1"
2) "job2"
3) "job3"
```

One-off command: `python -m mini_redis.client INCR visits`

## Tests

```bash
python -m unittest discover -s tests -v
```

There are 21 end-to-end tests. Each one starts a real server process and talks to it
over TCP. They cover every data type, expiry, pipelining, inline commands, binary-safe
values, concurrent clients and snapshots surviving a restart.

## Benchmark

```bash
python -m mini_redis --port 6380 --dbfilename ""
python bench.py --port 6380
```

On a typical laptop it handles about 10k sequential round trips a second, and about
70k operations a second when pipelined.

## How it works

| Piece | File | Notes |
|---|---|---|
| Protocol | `server.py` (`read_command`, `encode`) | Incremental RESP parser on `asyncio.StreamReader`, with size limits |
| Keyspace | `server.py` (`Store`) | Python `bytes`, `deque`, `dict` and `set`, plus a deadline map for TTLs |
| Commands | `server.py` (`@command`) | A registry with Redis-style arity checks |
| Persistence | `Store.dump` / `Store.load` | Writes a temp file, then renames it, so a crash never leaves a half-written snapshot |
| Client | `client.py` | RESP client and a REPL that formats replies like `redis-cli` |

## Not implemented (yet)

Pub/sub, transactions (`MULTI`/`EXEC`), sorted sets, AOF persistence, replication and
multiple databases.

## Author

Made by [b64957593-oss](https://github.com/b64957593-oss).
