"""Rough throughput check: SET/GET round trips, one at a time and pipelined.

Start a server first (python -m mini_redis --port 6380 --dbfilename ""), then:
    python bench.py --port 6380
"""

import argparse
import time

from mini_redis.client import Client, encode_command


def timed(label, n, fn):
    start = time.perf_counter()
    fn()
    elapsed = time.perf_counter() - start
    print(f"{label:<28} {n / elapsed:>10,.0f} ops/sec")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("-n", type=int, default=20000)
    a = parser.parse_args()

    with Client(port=a.port) as c:
        def one_by_one():
            for i in range(a.n):
                c.call("SET", f"bench:{i}", "value")

        def pipelined(batch=500):
            for start in range(0, a.n, batch):
                cmds = [("GET", f"bench:{i}") for i in range(start, min(start + batch, a.n))]
                c.sock.sendall(b"".join(encode_command(cmd) for cmd in cmds))
                for _ in cmds:
                    c.read()

        timed("SET, one round trip each", a.n, one_by_one)
        timed("GET, pipelined x500", a.n, pipelined)
        c.call("FLUSHDB")


if __name__ == "__main__":
    main()
