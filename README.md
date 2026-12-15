# fired

`fired` is a lightweight, production-quality Linux event-to-action dispatcher written in Rust. It monitors system events (such as UPower power changes, generic D-Bus signals, and custom process producers) and dispatches action processes according to declarative conditions, rate limits, debouncing, and stateful tracking.

## Architecture

- **Core Event Model**: Strongly typed events with immutable envelopes, strict validation, and explicit field invalidation support.
- **Beacons**: Ingestion sources including native UPower monitoring, D-Bus signal filters, and line-oriented process producers.
- **Selective State Store**: Bounded state retention maintaining object properties strictly referenced by active receiver conditions.
- **Execution Supervisor**: Concurrent and serial execution policies, process group lifecycle management, timeout and kill grace enforcement, output capping, and detached transient execution via `systemd-run --user`.
- **Control Protocol**: Length-prefixed JSON frames over a restricted-permission Unix socket, managed via `firedctl`.

## Installation

### Prerequisites

- Linux with Rust 1.89 or newer and Cargo

### Build, test, and install

```sh
cd fired

# Optional: run the test suite
make test

# Install as a regular user: ~/.local/bin/fired and ~/.local/bin/firedctl
make install

# Or install system-wide as root: /usr/local/bin/fired and /usr/local/bin/firedctl
sudo make install
```

Ensure `~/.local/bin` is in your `PATH` for a user install.

Installation can be customized with `PREFIX`, `BINDIR`, `DESTDIR`, and `CARGO`, for example:

```sh
make install PREFIX="$HOME/.local"
make install DESTDIR=/tmp/stage PREFIX=/usr
```

### Run the daemon

The `fired` binary starts the daemon directly. Run it in the foreground for testing, or in the background:

```sh
# Foreground
fired

# Background
fired &

# Or detach it from the terminal
nohup fired >/dev/null 2>&1 &
```

After changing configuration files, validate and apply them without restarting the daemon:

```sh
firedctl validate
firedctl reload
```

Stop a background daemon with:

```sh
firedctl shutdown
```

## Configuration

Configuration is loaded from a directory containing `fired.yaml` (main runtime settings), a `beacons/` directory, and a `receivers/` directory.

### Example `fired.yaml`
```yaml
daemon:
  execution:
    max_concurrent: 16
    queue_per_receiver: 32
    default_timeout_ms: 60000
  ingress:
    max_events_per_beacon: 128
    max_bytes_per_beacon: 524288
  state:
    max_objects_total: 32
    max_objects_per_beacon: 16
    max_fields_per_object: 8
  control:
    max_connections: 16
    read_timeout_ms: 5000
  logging:
    level: info
```

### Example Beacon (`beacons/upower.yaml`)
```yaml
name: upower
type: upower
description: "System power and battery monitor"
```

### Example Receiver (`receivers/low-battery.yaml`)
```yaml
name: low-battery
description: "Dispatch notification when battery percentage drops below 15%"
on:
  source: upower
  event: display-state-changed
  object_type: display-device
when:
  all:
    - field: state.Percentage
      operator: less_than
      value: 15
trigger: becomes_true
include_initial: true
execution:
  policy: serial
  queue_limit: 4
run:
  command: /usr/bin/notify-send
  args:
    - "Low Battery"
    - "Battery percentage is {{ state.Percentage | fixed(0) }}%."
  timeout_ms: 5000
```

## Control CLI (`firedctl`)

`firedctl` communicates with the running daemon over the Unix control socket.

- `firedctl status`: Display daemon health, uptime, and component metrics.
- `firedctl beacons [NAME]`: List or inspect beacons.
- `firedctl receivers [NAME]`: List or inspect receivers.
- `firedctl sources`: List ingestion sources.
- `firedctl emit --source SOURCE --event EVENT --kind KIND --data JSON`: Inject a test event.
- `firedctl test --receiver NAME --kind KIND --state-before JSON --state-after JSON --event-data JSON`: Simulate receiver evaluation offline.
- `firedctl reload`: Trigger a transactional configuration reload.
- `firedctl validate`: Validate local configuration files offline.
- `firedctl beacon-types`: List available beacon types and event catalogues.
- `firedctl session-env import`: Import user session environment variables.
- `firedctl logs`: Stream or grep daemon journald logs.
- `firedctl shutdown`: Request graceful daemon shutdown.

## License

Licensed under the MIT license.
