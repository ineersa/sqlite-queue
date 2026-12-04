# Develop and validate the package

Use PHP `^8.5` with Composer and the extensions declared in `composer.json`. Development dependencies include PDO SQLite for the Doctrine comparison; the broker itself uses `ext-sqlite3`. Run process and signal tests as a non-root user on Unix.

## Install dependencies

From the repository root:

```sh
	composer install
```

Install the locked dependencies rather than updating them as part of an unrelated change. Use the global `castor` prerequisite documented in [AGENTS.md](../AGENTS.md); Castor is not installed by Composer. Composer scripts are not used for QA.

## Run the checks

Apply formatting, then run all checks:

```sh
	env -u HATFIELD_SESSION_ID castor cs:fix
	env -u HATFIELD_SESSION_ID castor qa
```

`qa` runs Composer validation, formatting checks, PHPStan, and correctness tests. It runs every check even when an earlier one fails, then returns the first nonzero exit code. It does not run performance workloads or change formatting.

Unsetting `HATFIELD_SESSION_ID` gives disposable test children a separate environment. Worker-termination regressions in `StorageDeadlineTest` skip when that variable is present or the tests run as root; report skips by class and run those cases in an owned, untagged invocation. Correctness checks also run with Xdebug develop mode enabled; do not disable it to hide timer-lifetime failures. Disable Xdebug for performance measurements as described in the benchmark guide.

Use focused tasks while changing one component:

| Command | Scope |
| --- | --- |
| `castor cs:check` | Check formatting without edits. |
| `castor phpstan` | Analyze implementation and tooling. |
| `castor test --filter=StorageDeadlineTest` | Select tests by name. |
| `castor test:sqlite` | Queue engine and storage tests. |
| `castor test:broker` | Protocol, client, and broker tests. |
| `castor test:bench` | Benchmark correctness tests, not performance measurements. |

Use the same environment prefix for focused test commands. `castor test:flex` separately installs the package into a no-dev Flex application; it needs network access and is not part of ordinary QA.

## Read reports

Each task prints one JSON status line and saves diagnostics under `var/qa/<task>/`. Colons become hyphens: `cs:check` writes to `var/qa/cs-check/`. Start with `result.json` and `stderr.log`; other files include tool-native JSON, stdout logs, and PHPUnit's `junit.xml` when generated. `var/qa/result.json` is the aggregate QA result.

A `running` status or missing report is not a pass. Each task replaces its previous reports, so preserve evidence you need before rerunning it. Do not run the same task concurrently in one checkout.

Benchmark captures have a separate lifecycle and accumulate under `var/bench/`. See [the benchmark guide](../bench/README.md) for measurement requirements and [capture storage](../bench/README.md#manage-capture-storage) for safe cleanup. Do not use a blanket deletion of `var/` as a development step.
