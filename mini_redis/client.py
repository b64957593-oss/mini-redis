"""A small RESP client and an interactive shell, a stand-in for redis-cli.

    python -m mini_redis.client                  # interactive shell
    python -m mini_redis.client SET greeting hi  # one command, then exit
"""

import argparse
import shlex
import socket
import sys


class ReplyError(Exception):
    """An error reply from the server (a line starting with '-')."""


def encode_command(args):
    parts = [b"*%d\r\n" % len(args)]
    for arg in args:
        if isinstance(arg, int):
            arg = str(arg)
        if isinstance(arg, str):
            arg = arg.encode()
        parts.append(b"$%d\r\n%s\r\n" % (len(arg), arg))
    return b"".join(parts)


class Client:
    def __init__(self, host="127.0.0.1", port=6379, timeout=5.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.file = self.sock.makefile("rb")

    def close(self):
        self.file.close()
        self.sock.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def send(self, *args):
        self.sock.sendall(encode_command(args))

    def read(self):
        """Read one reply. Error replies are returned as ReplyError, not raised."""
        line = self.file.readline()
        if not line:
            raise ConnectionError("server closed the connection")
        kind, rest = line[:1], line[1:].rstrip(b"\r\n")
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            return ReplyError(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            size = int(rest)
            return None if size < 0 else self.file.read(size + 2)[:-2]
        if kind == b"*":
            size = int(rest)
            return None if size < 0 else [self.read() for _ in range(size)]
        raise ConnectionError(f"unexpected reply: {line!r}")

    def call(self, *args):
        self.send(*args)
        reply = self.read()
        if isinstance(reply, ReplyError):
            raise reply
        return reply


def show(reply):
    """Format a reply the way redis-cli does."""
    if isinstance(reply, ReplyError):
        return f"(error) {reply}"
    if reply is None:
        return "(nil)"
    if isinstance(reply, int):
        return f"(integer) {reply}"
    if isinstance(reply, str):
        return reply
    if isinstance(reply, bytes):
        text = reply.decode("utf-8", "backslashreplace")
        return '"' + text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n") + '"'
    if not reply:
        return "(empty array)"
    width = len(str(len(reply)))
    lines = []
    for i, item in enumerate(reply, 1):
        label = f"{i:>{width}}) "
        lines.append(label + show(item).replace("\n", "\n" + " " * len(label)))
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Mini Redis command-line client")
    parser.add_argument("-H", "--host", default="127.0.0.1")
    parser.add_argument("-p", "--port", type=int, default=6379)
    parser.add_argument("command", nargs="*", help="run one command and exit")
    a = parser.parse_args(argv)

    try:
        client = Client(a.host, a.port)
    except OSError as e:
        sys.exit(f"Could not connect to {a.host}:{a.port}: {e}")

    with client:
        if a.command:
            client.send(*a.command)
            print(show(client.read()))
            return
        prompt = f"{a.host}:{a.port}> "
        while True:
            try:
                line = input(prompt)
            except (EOFError, KeyboardInterrupt):
                print()
                return
            try:
                args = shlex.split(line)
            except ValueError as e:
                print(f"(error) {e}")
                continue
            if not args:
                continue
            if args[0].lower() in ("quit", "exit"):
                return
            try:
                client.send(*args)
                print(show(client.read()))
            except (ConnectionError, OSError) as e:
                sys.exit(f"Connection lost: {e}")


if __name__ == "__main__":
    main()
