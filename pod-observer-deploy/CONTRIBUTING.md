# Contributing

## Set up

You need Python 3.12 and a `kubectl`. The tests don't touch a cluster: put the fake
kubectl first on your PATH.

```bash
python3 -m venv scripts/.venv
scripts/.venv/bin/pip install -r scripts/requirements-hub.txt
PATH="$PWD/e2e/ui/bin:$PATH" ./run-tests.sh          # unit checks; the chart checks need helm
```

`./run-local.sh` runs the app against your current kube context, in shadow mode.

## Before you open a pull request

| You changed | Run |
|---|---|
| Python or a chart | `./run-tests.sh` |
| The dashboard | `cd e2e/ui && npm ci && npx playwright install chromium && ./run.sh` |
| How a fix is chosen or applied | `e2e/run.sh`, on a throwaway kind cluster ([scenarios](docs/development.md#tests)) |

The browser suites wait fixed times, so run them on a machine that isn't busy.

## How the code is laid out

[What's inside `scripts/`](docs/development.md#whats-inside-scripts) says what each module does. A
new `scripts/test_*.py` file is picked up on its own.

## Changing what gets fixed

Pod Observer acts on clusters while nobody is watching, so a new fix needs:

- evidence that it helps in exactly the case it's chosen for, and escalation when that
  evidence can't be read;
- a dry run, the budgets, `scope.*`, the opt-outs and the pause, all of which
  `remediators.py` and the watcher already apply;
- a check afterwards that the workload is healthy, and what happens when it isn't;
- only the permissions it needs, granted in the chart only when it's turned on;
- an opt-in annotation if it costs money, causes downtime or repeats work;
- tests for the case it fixes and for the nearest case it must leave alone.

Nothing deletes a workload, a volume or a namespace.
