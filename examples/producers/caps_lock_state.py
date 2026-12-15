#!/usr/bin/env python3
"""Emit JSON Lines events when the Caps Lock LED state changes."""

import glob
import json
import os
import subprocess
import time


def emit(message):
    print(json.dumps(message), flush=True)


def read_caps_lock_from_led():
    for path in sorted(glob.glob("/sys/class/leds/*::capslock/brightness")):
        try:
            with open(path, "r", encoding="ascii") as handle:
                return int(handle.read().strip()) != 0
        except (OSError, ValueError):
            continue
    return None


def read_caps_lock_from_xset():
    for binary in ("/usr/bin/xset", "/bin/xset"):
        if not os.path.exists(binary):
            continue
        try:
            result = subprocess.run(
                [binary, "q"], capture_output=True, text=True, timeout=2, check=False
            )
        except (OSError, subprocess.TimeoutExpired):
            continue
        if result.returncode != 0:
            continue
        for line in result.stdout.splitlines():
            if "Caps Lock:" in line:
                if line.strip().endswith("on"):
                    return True
                if line.strip().endswith("off"):
                    return False
    return None


def read_caps_lock():
    state = read_caps_lock_from_led()
    if state is None:
        state = read_caps_lock_from_xset()
    return state


def main():
    emit({"version": 1, "type": "ready"})
    last = None
    while True:
        state = read_caps_lock()
        if state is not None and state != last:
            last = state
            emit(
                {
                    "version": 1,
                    "type": "event",
                    "kind": "change",
                    "name": "caps-lock-changed",
                    "object": "keyboard:capslock",
                    "data": {"on": state},
                }
            )
        time.sleep(0.2)


if __name__ == "__main__":
    main()
