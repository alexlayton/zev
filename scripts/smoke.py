#! /usr/bin/env python3
"""Smoke test: real `zev connect` child, real Streamable HTTP, real proxy.

Layout (all on loopback, no tailnet needed):

    client --HTTP--> gateway (/fake) --HTTP--> connect (/mcp) --stdio--> echo-mcp

and `connect --url` in front of that same Streamable HTTP endpoint:

    client --HTTP--> gateway (/http) --HTTP--> connect --url --HTTP--> connect (/mcp)
"""

import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.request

BIN = "target/debug"
ANSI = re.compile(r"\x1b\[[0-9;]*m")
PORT = 8787


def post(url, payload, headers=None):
    hdrs = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
    hdrs.update(headers or {})
    req = urllib.request.Request(url, data=json.dumps(payload).encode(), headers=hdrs, method="POST")
    with urllib.request.urlopen(req, timeout=10) as response:
        return response.status, dict(response.headers), response.read()


def get(url):
    req = urllib.request.Request(url)
    with urllib.request.urlopen(req, timeout=10) as response:
        return response.status, response.read()


def open_stream(url):
    """Open the Streamable HTTP GET stream and read its first event.

    Leaves the stream open, the way an MCP client listening for
    server-initiated messages does.
    """
    status, headers, _ = post(
        url,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "zev-smoke", "version": "0"},
            },
        },
    )
    assert status == 200, status
    session = headers.get("mcp-session-id") or headers.get("Mcp-Session-Id")
    headers = {"mcp-session-id": session}
    post(url, {"jsonrpc": "2.0", "method": "notifications/initialized"}, headers)
    req = urllib.request.Request(url, headers={**headers, "Accept": "text/event-stream"})
    response = urllib.request.urlopen(req, timeout=10)
    print(f"GET stream -> {response.status} {response.readline()!r}")
    assert response.status == 200, response.status
    return response


def initialize(url):
    status, headers, body = post(
        url,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "zev-smoke", "version": "0"},
            },
        },
    )
    print(f"initialize -> {status} {body[:200]!r}")
    assert status == 200, status
    session = headers.get("mcp-session-id") or headers.get("Mcp-Session-Id")
    print(f"session: {session}")
    headers = {"mcp-session-id": session} if session else {}
    status, _, body = post(url, {"jsonrpc": "2.0", "method": "notifications/initialized"}, headers)
    print(f"initialized -> {status}")
    return headers


def exercise(url):
    headers = initialize(url)
    status, _, body = post(
        url,
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        headers,
    )
    print(f"tools/list -> {status} {body[:300]!r}")
    assert b"echo" in body, body

    status, _, body = post(
        url,
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "echo", "arguments": {"message": "hi zev"}},
        },
        headers,
    )
    print(f"tools/call -> {status} {body[:300]!r}")
    assert b"echo: hi zev" in body, body


def wait_for_route(name):
    # Registration happens every 10s, so the first beat may have been sent
    # before the gateway existed. Wait for one to land.
    deadline = time.time() + 15
    while True:
        status, body = get(f"http://127.0.0.1:{PORT}/api/routes")
        if status == 200 and f'"{name}"'.encode() in body:
            break
        assert time.time() < deadline, f"{name} never registered: {body!r}"
        time.sleep(0.5)
    print(f"routes -> {status} {body!r}")


def main():
    connect = subprocess.Popen(
        [
            f"{BIN}/zev",
            "connect",
            "--name",
            "fake",
            "--server",
            f"127.0.0.1:{PORT}",
            "--bind",
            "127.0.0.1",
            "--",
            f"{BIN}/zev-echo-mcp",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env={**os.environ, "NO_COLOR": "1"},
    )

    gateway = None
    passthrough = None
    try:
        # Wait for connect to report its port.
        deadline = time.time() + 30
        port = None
        while time.time() < deadline and port is None:
            line = connect.stdout.readline()
            print(f"[connect] {ANSI.sub('', line).rstrip()}")
            if "serving mcp" in line:
                plain = ANSI.sub("", line)
                port = int(re.search(r"port=(\d+)", plain).group(1))
        assert port, "connect never started serving"

        gateway = subprocess.Popen(
            [f"{BIN}/zev", "serve", "--local", f"127.0.0.1:{PORT}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env={**os.environ, "NO_COLOR": "1"},
        )
        for line in gateway.stdout:
            print(f"[gateway] {ANSI.sub('', line).rstrip()}")
            if "serving on" in line:
                break

        passthrough = subprocess.Popen(
            [
                f"{BIN}/zev",
                "connect",
                "--name",
                "http",
                "--server",
                f"127.0.0.1:{PORT}",
                "--bind",
                "127.0.0.1",
                "--url",
                f"http://127.0.0.1:{port}/mcp",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        wait_for_route("fake")
        exercise(f"http://127.0.0.1:{PORT}/fake")

        wait_for_route("http")
        exercise(f"http://127.0.0.1:{PORT}/http")

        # Ctrl-C must stop `connect --url` and `serve` promptly even while a
        # client holds an SSE stream open, and `serve` must still drain.
        stream = open_stream(f"http://127.0.0.1:{PORT}/http")
        try:
            for label, proc in (("connect --url", passthrough), ("serve", gateway)):
                proc.send_signal(signal.SIGINT)
                try:
                    code = proc.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    raise AssertionError(f"{label} did not stop within 6s")
                print(f"{label} stopped with {code}")
        finally:
            stream.close()

        print("SMOKE TEST PASSED")
        return 0
    finally:
        for proc in (passthrough, gateway, connect):
            if proc:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()


if __name__ == "__main__":
    sys.exit(main())
