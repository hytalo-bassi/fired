#!/usr/bin/env python3
"""Emit JSON Lines events when the BlueZ adapter Powered state changes."""

import json
import os
import subprocess
import sys
import time


def emit(message):
    print(json.dumps(message), flush=True)


def run_command(argv):
    if not os.path.exists(argv[0]):
        return None
    try:
        result = subprocess.run(
            argv, capture_output=True, text=True, timeout=2, check=False
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode != 0:
        return None
    return result.stdout


def read_powered_with_bluetoothctl():
    for binary in ("/usr/bin/bluetoothctl", "/bin/bluetoothctl"):
        output = run_command([binary, "show"])
        if output is None:
            continue
        for line in output.splitlines():
            key, _, value = line.partition(":")
            if key.strip() == "Powered":
                text = value.strip().lower()
                if text == "yes":
                    return True
                if text == "no":
                    return False
    return None


def read_powered_with_busctl():
    tree = None
    for binary in ("/usr/bin/busctl", "/bin/busctl"):
        tree = run_command([binary, "--system", "tree", "org.bluez"])
        if tree is not None:
            break
    if tree is None:
        return None
    adapter = None
    for line in tree.splitlines():
        path = line.strip()
        if path.startswith("/org/bluez/hci"):
            adapter = path.split()[0]
            break
    if adapter is None:
        return None
    for binary in ("/usr/bin/busctl", "/bin/busctl"):
        output = run_command(
            [
                binary,
                "--system",
                "get-property",
                "org.bluez",
                adapter,
                "org.bluez.Adapter1",
                "Powered",
            ]
        )
        if output is None:
            continue
        value = output.strip().split()[-1].lower()
        if value in ("true", "false"):
            return value == "true"
    return None


def read_powered():
    powered = read_powered_with_bluetoothctl()
    if powered is None:
        powered = read_powered_with_busctl()
    return powered


def main():
    emit({"version": 1, "type": "ready"})
    last = None
    while True:
        powered = read_powered()
        if powered is not None and powered != last:
            last = powered
            emit(
                {
                    "version": 1,
                    "type": "event",
                    "kind": "change",
                    "name": "bluetooth-power-changed",
                    "object": "bluetooth:adapter",
                    "data": {"powered": powered},
                }
            )
        sys.stdout.flush()
        time.sleep(0.5)


if __name__ == "__main__":
    main()
