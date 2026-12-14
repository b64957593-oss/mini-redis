"""End-to-end tests: start a real server process and talk to it over TCP."""

import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from mini_redis.client import Client, ReplyError, encode_command  # noqa: E402


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class ServerProcess:
    def __init__(self, dbfile):
        self.port = free_port()
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "mini_redis", "--port", str(self.port),
             "--dbfilename", dbfile, "--save-interval", "0"],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.05)
        self.proc.kill()
        raise RuntimeError("server did not start:\n" + self.proc.stdout.read())

    def client(self):
        return Client("127.0.0.1", self.port)

    def stop(self):
        try:
            with self.client() as c:
                c.call("SHUTDOWN")
            self.proc.wait(timeout=10)
        except (OSError, ConnectionError):
            self.proc.kill()
        finally:
            self.proc.stdout.close()


class MiniRedisTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.dbfile = os.path.join(cls.tmp.name, "dump.json")
        cls.server = ServerProcess(cls.dbfile)

    @classmethod
    def tearDownClass(cls):
        cls.server.stop()
        cls.tmp.cleanup()

    def setUp(self):
        self.c = self.server.client()
        self.c.call("FLUSHDB")

    def tearDown(self):
        self.c.close()

    # -- basics ------------------------------------------------------------- #

    def test_ping_and_echo(self):
        self.assertEqual(self.c.call("PING"), "PONG")
        self.assertEqual(self.c.call("PING", "hey"), b"hey")
        self.assertEqual(self.c.call("ECHO", "hello world"), b"hello world")

    def test_set_get_del(self):
        self.assertEqual(self.c.call("SET", "k", "v"), "OK")
        self.assertEqual(self.c.call("GET", "k"), b"v")
        self.assertEqual(self.c.call("EXISTS", "k", "k", "nope"), 2)
        self.assertEqual(self.c.call("DEL", "k", "nope"), 1)
        self.assertIsNone(self.c.call("GET", "k"))

    def test_binary_safe_values(self):
        blob = bytes(range(256)) + b"\r\n$3\r\n*1\r\n"
        self.c.call("SET", b"bin\x00key", blob)
        self.assertEqual(self.c.call("GET", b"bin\x00key"), blob)

    def test_large_value(self):
        big = b"x" * (2 * 1024 * 1024)
        self.c.call("SET", "big", big)
        self.assertEqual(self.c.call("STRLEN", "big"), len(big))
        self.assertEqual(self.c.call("GET", "big"), big)

    def test_set_options(self):
        self.assertEqual(self.c.call("SET", "k", "1", "NX"), "OK")
        self.assertIsNone(self.c.call("SET", "k", "2", "NX"))
        self.assertEqual(self.c.call("SET", "k", "3", "XX"), "OK")
        self.assertIsNone(self.c.call("SET", "missing", "x", "XX"))
        self.assertEqual(self.c.call("SET", "k", "4", "GET"), b"3")
        with self.assertRaises(ReplyError):
            self.c.call("SET", "k", "v", "NX", "XX")
        with self.assertRaises(ReplyError):
            self.c.call("SET", "k", "v", "EX", "0")

    def test_counters(self):
        self.assertEqual(self.c.call("INCR", "n"), 1)
        self.assertEqual(self.c.call("INCRBY", "n", "41"), 42)
        self.assertEqual(self.c.call("DECR", "n"), 41)
        self.assertEqual(self.c.call("DECRBY", "n", "50"), -9)
        self.c.call("SET", "s", "abc")
        with self.assertRaisesRegex(ReplyError, "not an integer"):
            self.c.call("INCR", "s")
        self.c.call("SET", "max", str(2**63 - 1))
        with self.assertRaisesRegex(ReplyError, "overflow"):
            self.c.call("INCR", "max")

    def test_append_mget_mset(self):
        self.assertEqual(self.c.call("APPEND", "a", "foo"), 3)
        self.assertEqual(self.c.call("APPEND", "a", "bar"), 6)
        self.c.call("MSET", "x", "1", "y", "2")
        self.c.call("LPUSH", "l", "z")
        self.assertEqual(self.c.call("MGET", "a", "x", "y", "l", "nope"),
                         [b"foobar", b"1", b"2", None, None])

    # -- expiry ------------------------------------------------------------- #

    def test_expiry(self):
        self.c.call("SET", "temp", "v", "PX", "150")
        self.assertGreater(self.c.call("PTTL", "temp"), 0)
        time.sleep(0.25)
        self.assertIsNone(self.c.call("GET", "temp"))
        self.assertEqual(self.c.call("TTL", "temp"), -2)

    def test_active_expiry_removes_untouched_keys(self):
        for i in range(50):
            self.c.call("SET", f"k{i}", "v", "PX", "100")
        time.sleep(0.6)
        info = self.c.call("INFO").decode()
        self.assertIn("db0:keys=0,expires=0", info)

    def test_ttl_and_persist(self):
        self.c.call("SET", "k", "v")
        self.assertEqual(self.c.call("TTL", "k"), -1)
        self.assertEqual(self.c.call("EXPIRE", "k", "100"), 1)
        self.assertEqual(self.c.call("TTL", "k"), 100)
        self.assertEqual(self.c.call("PERSIST", "k"), 1)
        self.assertEqual(self.c.call("TTL", "k"), -1)
        self.assertEqual(self.c.call("EXPIRE", "nope", "10"), 0)

    def test_set_clears_ttl_but_incr_keeps_it(self):
        self.c.call("SET", "n", "1", "EX", "100")
        self.c.call("INCR", "n")
        self.assertEqual(self.c.call("TTL", "n"), 100)
        self.c.call("SET", "n", "5")
        self.assertEqual(self.c.call("TTL", "n"), -1)

    # -- data types --------------------------------------------------------- #

    def test_lists(self):
        self.assertEqual(self.c.call("RPUSH", "l", "a", "b", "c"), 3)
        self.assertEqual(self.c.call("LPUSH", "l", "z"), 4)
        self.assertEqual(self.c.call("LRANGE", "l", "0", "-1"), [b"z", b"a", b"b", b"c"])
        self.assertEqual(self.c.call("LRANGE", "l", "-2", "100"), [b"b", b"c"])
        self.assertEqual(self.c.call("LRANGE", "l", "5", "10"), [])
        self.assertEqual(self.c.call("LINDEX", "l", "-1"), b"c")
        self.assertEqual(self.c.call("LPOP", "l"), b"z")
        self.assertEqual(self.c.call("RPOP", "l", "2"), [b"c", b"b"])
        self.assertEqual(self.c.call("LLEN", "l"), 1)
        self.c.call("LPOP", "l")
        self.assertEqual(self.c.call("EXISTS", "l"), 0, "empty lists are removed")

    def test_hashes(self):
        self.assertEqual(self.c.call("HSET", "h", "name", "ada", "age", "36"), 2)
        self.assertEqual(self.c.call("HSET", "h", "age", "37"), 0)
        self.assertEqual(self.c.call("HGET", "h", "age"), b"37")
        self.assertEqual(self.c.call("HINCRBY", "h", "age", "3"), 40)
        self.assertEqual(self.c.call("HLEN", "h"), 2)
        all_ = self.c.call("HGETALL", "h")
        self.assertEqual(dict(zip(all_[::2], all_[1::2])), {b"name": b"ada", b"age": b"40"})
        self.assertEqual(self.c.call("HDEL", "h", "name", "age", "nope"), 2)
        self.assertEqual(self.c.call("TYPE", "h"), "none")

    def test_sets(self):
        self.assertEqual(self.c.call("SADD", "s", "a", "b", "b", "c"), 3)
        self.assertEqual(self.c.call("SISMEMBER", "s", "a"), 1)
        self.assertEqual(self.c.call("SCARD", "s"), 3)
        self.c.call("SADD", "t", "b", "c", "d")
        self.assertEqual(self.c.call("SINTER", "s", "t"), [b"b", b"c"])
        self.assertEqual(self.c.call("SUNION", "s", "t"), [b"a", b"b", b"c", b"d"])
        self.assertEqual(self.c.call("SDIFF", "s", "t"), [b"a"])
        self.assertEqual(self.c.call("SREM", "s", "a", "zz"), 1)

    def test_wrongtype(self):
        self.c.call("LPUSH", "l", "x")
        for cmd in (("GET", "l"), ("HGET", "l", "f"), ("SADD", "l", "m"), ("INCR", "l")):
            with self.assertRaisesRegex(ReplyError, "WRONGTYPE"):
                self.c.call(*cmd)

    def test_keys_type_rename(self):
        self.c.call("MSET", "user:1", "a", "user:2", "b", "post:1", "c")
        self.assertEqual(sorted(self.c.call("KEYS", "user:*")), [b"user:1", b"user:2"])
        self.assertEqual(self.c.call("TYPE", "user:1"), "string")
        self.c.call("RENAME", "user:1", "user:9")
        self.assertEqual(self.c.call("GET", "user:9"), b"a")
        self.assertEqual(self.c.call("DBSIZE"), 3)

    # -- protocol ----------------------------------------------------------- #

    def test_errors(self):
        with self.assertRaisesRegex(ReplyError, "unknown command"):
            self.c.call("NOPE")
        with self.assertRaisesRegex(ReplyError, "wrong number of arguments"):
            self.c.call("GET")

    def test_pipelining(self):
        commands = [("SET", f"p{i}", str(i)) for i in range(200)] + [("GET", "p199")]
        payload = b"".join(encode_command(c) for c in commands)
        self.c.sock.sendall(payload)
        replies = [self.c.read() for _ in commands]
        self.assertEqual(replies[:200], ["OK"] * 200)
        self.assertEqual(replies[-1], b"199")

    def test_inline_commands(self):
        with socket.create_connection(("127.0.0.1", self.server.port)) as s:
            s.sendall(b"SET inline works\r\nGET inline\r\n")
            data = b""
            while data.count(b"\r\n") < 3:
                data += s.recv(1024)
        self.assertEqual(data, b"+OK\r\n$5\r\nworks\r\n")

    def test_concurrent_clients(self):
        clients = [self.server.client() for _ in range(10)]
        try:
            for c in clients:
                c.send("INCR", "shared")
            results = sorted(c.read() for c in clients)
            self.assertEqual(results, list(range(1, 11)))
        finally:
            for c in clients:
                c.close()


class PersistenceTest(unittest.TestCase):
    def test_snapshot_survives_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            dbfile = os.path.join(tmp, "dump.json")
            server = ServerProcess(dbfile)
            with server.client() as c:
                c.call("SET", "name", "mini")
                c.call("SET", "gone", "soon", "PX", "200")
                c.call("SET", "later", "yes", "EX", "1000")
                c.call("RPUSH", "list", "a", "b")
                c.call("HSET", "hash", "f", "v")
                c.call("SADD", "set", "x", "y")
            server.stop()  # SHUTDOWN saves a snapshot
            time.sleep(0.3)

            server = ServerProcess(dbfile)
            try:
                with server.client() as c:
                    self.assertEqual(c.call("GET", "name"), b"mini")
                    self.assertIsNone(c.call("GET", "gone"))
                    self.assertGreater(c.call("TTL", "later"), 990)
                    self.assertEqual(c.call("LRANGE", "list", "0", "-1"), [b"a", b"b"])
                    self.assertEqual(c.call("HGET", "hash", "f"), b"v")
                    self.assertEqual(c.call("SMEMBERS", "set"), [b"x", b"y"])
            finally:
                server.stop()


if __name__ == "__main__":
    unittest.main()
