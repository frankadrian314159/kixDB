# Shell and desktop app

## kix

```
kix [DATA_DIR | SCRIPT.q] [-D dir] [-p port] [-t ms] [--connect host[:port]] [-U user] [-P password] [-Q expr]...
    [-i script.q]... [--allow-shell] [--interpret] [-- ARGS]
```

Without a data directory the workspace is in memory. `-Q` (also `-q`, `-c`) and `-i` (also `-f`) run an expression or a
script and exit. `-p` serves the workspace over IPC on the loopback address, without a password, and `-t` sets the
timer before the script runs, as `\t` does. Input continues over lines while a bracket, brace or string is open.
Functions run as [compiled code](bytecode-design.md); `--interpret` walks their syntax trees instead, and `.kix.code f`
shows the instructions of `f`.

At the end of input that is not typed (a pipe, a file, `</dev/null`), `kix` goes on serving while a port is open or the
timer runs.

`\\` and `exit n` end `kix`: nothing after them runs, `.z.exit` is called, the workspace is saved, and the process ends
with the code `n` (0 for `\\`; `exit` typed alone ends it too). They work from what is typed, from scripts and `-Q`, and
from the timer while no port is open. Unlike in kdb+, clients cannot end the process: for them, and for the timer while a
port is open, they signal `'access`. In the desktop app `exit` signals `'nyi` and `\\` does nothing.

q's `\` commands work (see [language.md](language.md#system-commands)). Only what is typed here or in a startup script
may [set `\p` and `\cd`](ipc.md#shell-commands). `\t 1000` calls `.z.ts` every second; `.z.pi` and
`.z.exit` take the shell's input and hear it leave ([callbacks](ipc.md#callbacks)). Arguments after `--` are in `.z.x`.

Any other `\` command runs in the system's shell (`\ls`; see [shell commands](ipc.md#shell-commands)), unless the shell
listens for clients (`-p`, `\p`), which then needs `--allow-shell`. What servers it is connected to send is run while
it waits for input ([receiving](ipc.md#receiving)).

Values print as in q's console: a list of mixed values one item a line, dictionaries and tables in columns, floats to 7
significant digits (`\P 12` shows more, `\P 0` all), and no more than 25 lines of 80 characters, with `..` where output
is cut (`\c 50 200` changes that). A script that reads the shell's output should set `\P` and `\c` first.

| Command | Does |
| --- | --- |
| `.tables` `.views` `.functions` `.vars` | list objects |
| `.meta TABLE` | columns, types, keys, attributes |
| `.schema [NAME]` | q definition of an object |
| `.import [--new] FILE TABLE` | load CSV |
| `.export FILE QUERY` | write a query's result as CSV |
| `.read FILE` | run a script |
| `.plan QUERY` | how a query would run |
| `.timer on\|off` | time each command |
| `.storage` `.checkpoint` | storage statistics, write a snapshot |
| `.help` `.quit` | help, exit |

With `--connect` (`tcps://host:port` for TLS), expressions as well as `.import`, `.schema` and `.plan` run against the
remote server or `kix-cluster` gateway.

## kix-gui

```
cargo run --release --features gui --bin kix-gui -- [DATA_DIR] [--embedded] [--allow-shell]
cargo run --release --features gui --bin kix-gui -- --connect [tcps://]HOST[:PORT] [-U USER] [-P PASSWORD] [--tls] [--tls-ca FILE]
```

Without `--connect` it uses a server already listening on `127.0.0.1:5000` (credentials from `KIX_USER` and
`KIX_PASSWORD`), or starts one in its own process with a generated password. `--embedded` opens no port. The server it
starts runs [shell commands](ipc.md#shell-commands) only with `--allow-shell`; an embedded workspace runs them.

* **Navigation:** namespaces, filter, tables, views, functions, dictionaries and variables.
* **Datasheet:** scrollable grid with a row limit, q filter and column sorting; editing, adding and deleting rows of
  keyed tables. A partitioned table is read a partition at a time, with no filter only until the row limit is reached
  (a filter is tried on every partition, to count the matching rows); it is sorted only where all matching rows fit the
  limit.
* **Meta / design:** column types, keys, attributes and a script of the table.
* **Query pad:** `Ctrl+Enter` or `F5` runs the selection or the whole pad in the background; result grids, console
  output and plan view.
* **Data:** CSV import and export, streaming bulk load, and a sample tick database.
