# Knowledge example walkthrough

This walkthrough uses the sample retail catalog and Markdown wiki in this directory. Review [the example README](README.md) for the current database limitations before starting.

## Before you start

Install a JDK, Rust with cargo, Bun, uv and buf (the UI code generation and the bridge build run buf), and the Python environment for `ai/knowledge`. The demo starts local services and writes data under `examples/knowledge-demo/.data` by default. The default server, UI bridge, and web ports are 8080, 8081, and 5173. Inspect `run_demo.sh` and choose unused ports before running anything on a shared machine.

## Run the example

From this directory, the script can start the server and UI, load the sample catalog, and synchronize the wiki:

```sh
./run_demo.sh up
./run_demo.sh sync
```

The `--server-only` option starts without the UI toolchain. Use `./run_demo.sh up --auth` to enable authorization; run `./run_demo.sh reset` before switching between authorization modes (this deletes demo data). See the [Quickstart](../../docs/usage/ontology.md#quickstart) for token setup and the reset-before-switch rule. Consult `run_demo.sh` for available options and their prerequisites.

With the server running, these commands demonstrate related operations:

```sh
./run_demo.sh showcase
./run_demo.sh generate
./run_demo.sh ontology
./run_demo.sh export --format turtle
```

`showcase` loads the larger sample catalog; `ontology` uses it. The generator derives snippets from catalog metadata, while the ontology command imports sample typed pages. Export writes a Turtle file under the demo data directory. Review the generated data before relying on it.

When finished, stop the processes with `./run_demo.sh down`. The separate `reset` command removes demo data; do not run it if that data must be retained.
