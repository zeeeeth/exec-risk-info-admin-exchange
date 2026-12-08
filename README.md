# Optivex

You are working with **Optivex**, Optiver's own financial exchange. Your task is to design and implement their live trading system supporting the features defined in the protobuf contracts in [`proto/`](proto/).

## Business Model

Clients of the exchange purchase services independently:

| Service         | Description                                                      | Min. concurrent clients |
| --------------- | ---------------------------------------------------------------- | ----------------------- |
| **Info**        | Real-time market data feed (top-of-book, price depth, trades)    | 500                     |
| **Execution**   | Order entry and management (insert, cancel, trade notifications) | 100                     |
| **Risk Limits** | Per-user and per-instrument risk configuration and enforcement   | 50                      |

Each user's purchased services are listed in the [user data file](#user-data-file). Your exchange must enforce that a user can only access the services they have purchased — at the component level (reject unauthorized users at login) or at the message level (accept login but reject individual operations).

## System Overview

Clients of your exchange will connect via TCP to the public endpoints of your **components**. Each component can implement one or more protocols, which are defined in the `proto/` directory. Internally, you can organize your solution in whatever way you see fit, as long as you implement all the protocols defined in the `proto/` directory. The one exception is the **order book**: it must be a dedicated separate component that does not require authentication (`authRequired: false`), as it is an internal service that other components connect to. Orderbook cannot be combined with other components.

A pre-populated [user data file](#user-data-file) is provided during testing. You can use it for state that needs to persist between restarts — but the file is recreated for each test, so don't rely on any other persistent storage.

## Technical Constraints

- A *component* is a TCP server listening on a single port. Each component may connect to other components via TCP.
- The original protocols may be extended with new messages and services, but they must remain compatible with the original version for the automated system tests to pass. The system tests will only use messages defined in the original `proto/` files — custom extensions will not be tested.
- The `request_id` field is used to match requests to responses. It must be set to the same value in the request and response messages.
- Every response message must contain an `error_message` field.
- Floating-point numbers have 4 decimal places of precision.

## Project Structure

```
├── proto/                         # Protobuf contracts your components must implement
├── src/
│   ├── application/               # BaseApplication: config loading, logging, signal handling
│   │   ├── config_schema.json     # JSON Schema for component runtime config
│   │   └── data_file_schema.json  # JSON Schema for the user data file
│   ├── connection/                # TCP connectivity library (non-blocking sockets, message codec)
│   └── sample_app/                # Ping-pong reference implementation — start here
├── tests/                         # Unit tests (pytest)
├── build_proto.sh                 # Generates the Python protobuf bindings into src/proto/
├── deployment_config.json         # Describes your components, protocols, and ports
├── deployment_config_schema.json  # JSON Schema for the above
└── pyproject.toml                 # Project metadata, dependencies, and entry points
```

Imports use the `src/` directory as root (configured via `pythonpath = ["src"]` in `pyproject.toml`), e.g. `from application.application import BaseApplication`, `from connection.tcp_connection_manager import TcpConnectionManager`.

## Key Concepts

### BaseApplication

`BaseApplication` (`src/application/application.py`) is the base class all your components should extend. It handles config loading and validation, logging setup, and graceful shutdown. Implement `_start()` in your subclass.

### Entry Points

Each component must be registered as a **console-script** entry point in `pyproject.toml` under `[project.scripts]`. For example:

```toml
[project.scripts]
sample-app = "sample_app.main:main"
my-order-book = "order_book.main:main"
```

The `packageName` field in `deployment_config.json` must match the console-script name exactly (e.g. `"my-order-book"`). The test runner uses this name to locate and launch the component binary.

### Component Configuration

Each component receives its runtime config via `-c <path>` on the command line. The config is validated against `src/application/config_schema.json` on startup. The key fields are:

| Field          | Required | Description                                                                                                                     |
| -------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `logLevel`     | Yes      | `DEBUG`, `INFO`, `WARN`, or `ERROR`                                                                                             |
| `logDirectory` | Yes      | Directory where log files are written                                                                                           |
| `listenOn`     | Yes      | `{ host, port }` — address the component listens on                                                                             |
| `connectTo`    | No       | Map of target component names to `{ host, port }` — keys must match the `name` field in [Deployment Config](#deployment-config) |
| `dataFilePath` | Yes      | Path to the JSON user data file                                                                                                 |

### User Data File

The user data file follows the schema in `src/application/data_file_schema.json`. It contains an array of users, each with:

| Field       | Description                                                           |
| ----------- | --------------------------------------------------------------------- |
| `username`  | Unique username for authentication                                    |
| `password`  | Password for authentication                                           |
| `full_name` | Full display name of the user                                         |
| `services`  | Array of purchased services: `"info"`, `"execution"`, `"risk_limits"` |

Example:

```json
{
    "users": [
        {
            "username": "trader1",
            "password": "secret",
            "full_name": "Alice Trader",
            "services": ["info", "execution"]
        }
    ]
}
```

Components that require authentication must read this file to validate credentials **and** enforce service-based access control. A user must only be able to use the services listed in their `services` array. See the [Business Model](#business-model) section for details.

The admin service is the **one exception** as it is not accessible to end-users. System tests will log in with the username `admin` and the password `password` to create instruments.

Trading clients can change their own risk limits. Check the protocol to try to understand how this works.

## Adding a New Protobuf Message

Edit any `.proto` file in [`proto/`](proto/), then regenerate the Python bindings:

```bash
bash build_proto.sh
```

This regenerates the `*_pb2.py` / `*_pb2.pyi` files under `src/proto/`. The generated code is **not** committed (it is git-ignored), so you must run this after cloning and again whenever you change a `.proto` file.

## Adding a New Service

1. Create a package directory under `src/` (e.g., `src/my_service/`) with a `main.py` that subclasses `BaseApplication` and exposes a `main()` function.
2. Register it as a console-script in `pyproject.toml` under `[project.scripts]` (see [Entry Points](#entry-points)).
3. Run `uv sync` so the new entry point is installed into the virtual environment.
4. Add an entry for the new component to `deployment_config.json` (see [Deployment Config](#deployment-config)) declaring its `packageName`, `protocols`, `authRequired`, and `listenOn`/`connectTo` ports.

## Deploying and Testing

You can test your changes with local tests and create your own branches. When you are ready to push to `production`, push your changes to the `release` branch in Gitea. This triggers the CI/CD pipeline, which builds your project and runs the complete automated system test suite.

When pushing to `release`. Make sure your code doesn't have syntax errors and is well tested before pushing. The CI/CD environment is a shared resource, not a debugging tool. Program managers will be monitoring how often and how well you release, just like a real engineering team.

### Deployment Config

`deployment_config.json` describes your full deployment. It has two top-level fields:

- **`components`** — an array of component configurations, each with:
  - `name` — a unique identifier for the component.
  - `packageName` — the console-script entry point name (see [Entry Points](#entry-points)).
  - `protocols` — which protocols this component implements (`admin`, `order_book`, `info`, `execution`, `risk_limits`).
  - `authRequired` — whether clients must log in before sending requests. The order book component must be `false` (it is an internal service); everything else is up to you.
  - `config` — the component's runtime config (see [Component Configuration](#component-configuration)).
- **`systemTests`** — which test suites to run (see [Incremental Testing](#incremental-testing)).
- **`runPerformanceTests`** _(optional, default `false`)_ — set `true` to also run the performance suite. Only takes effect when all four `systemTests` are listed; off by default because it is slow.

Full specification is in `deployment_config_schema.json`.

### How Tests Run

The CI pipeline reads your `deployment_config.json` to determine which components to start and which tests to run. For each test:

1. **Dependency resolution** — the required protocols are determined from the test's needs and the `connectTo` fields of your components.
2. **Start order** — components are started in dependency order (a component's `connectTo` targets are started first).
3. **Config overrides** — the test runner rewrites several fields in your component config at runtime: `listenOn` and `connectTo` ports are replaced with ephemeral ports, and `logDirectory` and `dataFilePath` are pointed to temporary paths. Do not hardcode any of these values in your component logic; always read them from the config.
4. **Startup** — each component must accept TCP connections on its assigned port within **2 seconds**, or the test will fail.
5. **Execution** — tests run with parallel workers, so your components must handle concurrent connections. Each test simulates a single trading day, and components are torn down between tests; do not rely on persistent state.

### Incremental Testing

The `systemTests` array controls which test suites are run. You can test incrementally by listing only the protocols you have implemented so far:

```json
"systemTests": ["order_book"]
```

As you implement more protocols, add them to the array. The available test suites and their protocol dependencies are:

| Test Suite    | Requires Protocols                  |
| ------------- | ----------------------------------- |
| `order_book`  | `order_book`, `admin`               |
| `info`        | `info`, `order_book`, `admin`       |
| `execution`   | `execution`, `order_book`, `admin`  |
| `risk_limits` | `risk_limits`, `execution`, `admin` |

### Performance Tests (opt-in)

The performance suite is slow, so it is **off by default**. To enable it, add to `deployment_config.json`:

```json
"runPerformanceTests": true
```

It runs **only** when this flag is `true` *and* `systemTests` lists all four suites — otherwise it is skipped (the CI log says why). Enable it once your exchange is complete.

## Student Milestones

After the System Design Labs, submit a `DESIGN.md` file to the `/release` branch. Outline: component ownership (Risk + Info or Orderbook), how components communicate, responsibility of each component, Insert/Cancel/Full & Partial Fill data flow, exchange initialisation flow, data structures and algorithms used, edge cases identified and priority of addressing them.


# Setting Up Your Development Environment

## 1. Setup
Save your git credentials so you only have to type your password once.
```bash
git config --global credential.helper store
```

## 2. Clone the repository on to your Optibook
You **need** to use `http` instead of `https` in  your clone URL.
```bash
git clone http://git-2026-ams-ck-tech.optibook.net/ams-ck-tech/optivex-team8.git
# at this point, you may receive a popup at the top middle bar asking for your username, then password. Use your gitea credentials.

cd optivex-team8
```

## 3. Install dependencies and activate the virtual environment

```bash
uv sync && source .venv/bin/activate
```

## 4. Generate the protobuf bindings

The generated protobuf code is not committed, so generate it before running or testing anything:

```bash
bash build_proto.sh
```

## 5. Run the sample app to see the framework in action

See [src/sample_app/README.md](src/sample_app/README.md) for details.

## 6. Read [proto/README.md](proto/README.md)

It describes every message your components must implement, and is the best place to understand the full scope of the system.
