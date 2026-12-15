# fired example configuration

This directory is a complete example configuration demonstrating multiple Beacons and Receivers:

| Beacon | Type | Receivers |
| --- | --- | --- |
| `upower` | `upower` | `ac-connected`, `ac-disconnected`, `battery-low` |
| `bluetooth` | `process` | `bluetooth` |
| `caps-lock` | `process` | `caps-lock` |

The UPower receivers use retained state:

- `ac-connected`: fires when `system_on_battery` becomes `false` and includes `state.Percentage` in the notification.
- `ac-disconnected`: fires when `system_on_battery` becomes `true` and includes `state.Percentage`.
- `battery-low`: fires when `state.Percentage` drops below 20% while `state.State` is `discharging`.

The Bluetooth and Caps Lock examples use `process` Beacons with small Python polling producers in `producers/`:

- `producers/bluetooth_state.py` watches the BlueZ adapter powered state via `bluetoothctl`, falling back to `busctl`.
- `producers/caps_lock_state.py` watches `/sys/class/leds/*::capslock/brightness`, falling back to `xset q`.

## Validate

From the `fired` repository root:

```sh
firedctl --config examples validate
```

## Test receivers offline

```sh
# AC disconnected at 19%
firedctl --config examples test ac-disconnected \
  --kind change \
  --object /org/freedesktop/UPower/devices/DisplayDevice \
  --state-before '{"Percentage":25.0,"State":"discharging","system_on_battery":false}' \
  --state-after '{"Percentage":19.0,"State":"discharging","system_on_battery":true}'

# Bluetooth powered on
firedctl --config examples test bluetooth \
  --kind change \
  --event-data '{"powered":true}'

# Caps Lock on
firedctl --config examples test caps-lock \
  --kind change \
  --event-data '{"on":true}'
```

## Run

The process producer scripts use relative paths (`producers/...`), so start the daemon from this directory:

```sh
cd examples
fired --config .
```

Inspect the running daemon:

```sh
firedctl status
firedctl beacons
firedctl receivers
```

The receiver commands use `/usr/bin/notify-send`. Change `run.command` in the receiver files if your desktop uses a different notification command.
