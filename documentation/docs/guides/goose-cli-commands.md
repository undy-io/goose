---
sidebar_position: 7
title: CLI Commands
sidebar_label: CLI Commands
toc_max_heading_level: 4
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

goose provides a command-line interface (CLI) with commands for managing sessions, configurations and extensions. This guide covers the main CLI commands and interactive session features.

## Flag Naming Conventions

goose CLI follows consistent patterns for flag naming to make commands intuitive and predictable:

- **`--session-id`**: Used for session identifiers (e.g., `20251108_1`)
- **`--schedule-id`**: Used for schedule job identifiers (e.g., `daily-report`)
- **`-n, --name`**: Used for human-readable names
- **`--path`**: Used for file paths (legacy support)
- **`-o, --output`**: Used for output file paths
- **`-r, --resume` or `-r, --regex`**: Context-dependent (resume for sessions, regex for filters)
- **`-v, --verbose`**: Used for verbose output
- **`-l, --limit`**: Used for limiting result counts
- **`-f, --format`**: Used for specifying output formats
- **`-w, --working_dir`**: Used for working directory filters

### Core Commands

#### help
Display the help menu.

**Usage:**
```bash
goose --help
```

---

#### configure
Configure goose settings - providers, extensions, etc.

**Usage:**
```bash
goose configure
```

:::tip Type to Filter
When selecting from menus in `goose configure`, start typing to filter options in real-time. This works for lists of providers, extensions, and tools.
:::

---

#### info [options]
Shows goose information, including the version, configuration file location, session storage, and logs.

**Options:**
- **`-v, --verbose`**: Show detailed configuration settings, including environment variables and enabled extensions

**Usage:**
```bash
goose info
```

---

#### version
Check the current goose version you have installed.

**Usage:**
```bash
goose --version
```

---

#### update [options]
Update the goose CLI to a newer version.

**Options:**
- **`--canary, -c`**: Update to the canary (development) version instead of the stable version
- **`--reconfigure, -r`**: Forces goose to reset configuration settings during the update process

**Usage:**
```bash
# Update to latest stable version
goose update

# Update to latest canary version
goose update --canary

# Update and reconfigure settings
goose update --reconfigure
```

---

#### completion
Generate shell-specific scripts to enable tab completion of goose commands, subcommands, and options. The script is printed to stdout, so you need to redirect it to the appropriate location for your shell and then reload or source your shell configuration.

Once installed, you can:
- Press Tab to see available commands and subcommands
- Complete command names and flags automatically
- Discover options without checking `--help`

**Arguments:**
- **`<SHELL>`**: The shell to generate completions for. Supported shells: `bash`, `elvish`, `fish`, `nu`, `powershell`, `zsh`

**Usage:**
```bash
# Generate completion script for your shell (outputs to stdout)
goose completion bash
goose completion zsh
goose completion fish
goose completion nu
```

**Installation by Shell:**

<Tabs groupId="shells">
<TabItem value="zsh" label="Zsh" default>

Add this line to your `~/.zshrc`:

```bash
eval "$(goose completion zsh)"
```

Then reload your shell:
```bash
source ~/.zshrc
```

</TabItem>
<TabItem value="bash" label="Bash">

Add this line to your `~/.bashrc` or `~/.bash_profile`:

```bash
eval "$(goose completion bash)"
```

Then reload your shell:
```bash
source ~/.bashrc
```

</TabItem>
<TabItem value="fish" label="Fish">

```bash
goose completion fish > ~/.config/fish/completions/goose.fish
```

Then restart your terminal or run `exec fish`.

</TabItem>
<TabItem value="nu" label="Nushell">

```nu
let autoload_dir = ($nu.user-autoload-dirs | first)
mkdir $autoload_dir
goose completion nu | save --force ($autoload_dir | path join "goose.nu")
```

Then restart Nushell or run:
```nu
source (($nu.user-autoload-dirs | first) | path join "goose.nu")
```

</TabItem>
<TabItem value="powershell" label="PowerShell">

Add this line to your PowerShell profile:

```powershell
goose completion powershell | Out-String | Invoke-Expression
```

Then reload your profile:
```powershell
. $PROFILE
```

</TabItem>
</Tabs>

:::tip Testing
After installing and reloading your shell, test completion by typing `goose ` and pressing Tab to see available commands, or `goose session --` and Tab to see available options.
:::

---

### Session Management

:::info Session Storage Migration
Starting with version 1.10.0, goose uses a SQLite database (`sessions.db`) instead of individual `.jsonl` files.
Your existing sessions are automatically imported to the database. Legacy `.jsonl` files remain on disk but are no longer managed by goose.
:::

#### session [options]
Start or resume interactive chat sessions.

**Basic Options:**
- **`--session-id <session_id>`**: Specify a session by its ID (e.g., '20251108_1')
- **`-n, --name <name>`**: Give the session a name
- **`--path <path>`**: Legacy parameter for specifying session by file path
- **`-r, --resume`**: Resume a previous session
- **`--edit`**: Open the session's conversation in your editor (`$VISUAL` / `$EDITOR` / `vi`) as YAML. Edit, trim, or rewrite messages, then save and close to continue the session with the edited conversation. Must be used with `--resume`. Can be combined with `--fork` to create a new session from the edited result.
- **`--fork`**: Create a new duplicate session with copied history. Must be used with `--resume`. Provide `--name` or `--session-id` to fork a specific session. Otherwise, forks the most recent session.
- **`--history`**: Show previous messages when resuming a session
- **`--container <container_id>`**: Run extensions inside a [Docker container](/docs/tutorials/goose-in-docker#running-extensions-in-docker-containers).
- **`--debug`**: Enable debug mode to output complete tool responses, detailed parameter values, and full file paths
- **`--max-tool-repetitions <NUMBER>`**: Set the maximum number of times the same tool can be called consecutively with identical parameters. Helps prevent infinite loops.
- **`--max-turns <NUMBER>`**: Set the maximum number of turns allowed without user input (default: 1000)

**Extension Options:**
- **`--with-extension <command>`**: Add stdio extensions. Format: `[name:]ENV1=val1 command args...`. Without the optional `name:`, the extension is named after the command — which is the launcher, not the server, for anything started through one (`npx`, `python -m ...`, `uvx`). That name prefixes every tool the server exposes (`npx__search`), and extensions started by the same launcher would otherwise collide, so goose names colliding ones after their full command line instead. Give an explicit name to control it: `--with-extension "memory:npx -y @modelcontextprotocol/server-memory"` exposes `memory__search`.
- **`--with-streamable-http-extension <url>`**: Add remote extensions over Streamable HTTP
- **`--with-builtin <id>`**: Enable built-in extensions (e.g., 'developer', 'computercontroller')

**Usage:**
```bash
# Start a basic session
goose session -n my-project

# Resume a previous session
goose session --resume -n my-project
goose session --resume --session-id 20251108_2
goose session --resume --path ./session.json    # exported session
goose session --resume --path ./session.jsonl   # legacy session storage

# Fork a specific session by name
goose session --resume --fork --name my-project

# Fork the most recent session and show message history
goose session --resume --fork --history

# Edit a session's conversation in your editor
goose session --resume --session-id 20251108_2 --edit

# Edit and fork — create a new session from the edited conversation
goose session --resume --session-id 20251108_2 --fork --edit --history

# Start with extensions
goose session --with-extension "npx -y @modelcontextprotocol/server-memory"

# Name an extension explicitly (tools become memory__*, not npx__*)
goose session --with-extension "memory:npx -y @modelcontextprotocol/server-memory"
goose session --with-builtin developer
goose session --with-streamable-http-extension "http://localhost:8080/mcp"

# Advanced: Mix multiple extension types
goose session \
  --with-extension "echo hello" \
  --with-streamable-http-extension "http://localhost:8080/mcp" \
  --with-builtin "developer"

# Control session behavior
goose session -n my-session --debug --max-turns 25
```

---

#### session list [options]
List all saved sessions.

**Options:**
- **`-f, --format <format>`**: Specify output format (`text` or `json`). Default is `text`
- **`--ascending`**: Sort sessions by date in ascending order (oldest first)
- **`-w, --working_dir <path>`**: Filter sessions by working directory
- **`-l, --limit <number>`**: Limit the number of results

**Usage:**
```bash
# List all sessions in text format (default)
goose session list

# List sessions in JSON format
goose session list --format json

# Sort sessions by date in ascending order
goose session list --ascending

# Filter sessions by working directory
goose session list -w ~/projects/myapp

# List only the 10 most recent sessions
goose session list --limit 10
```

---

#### session remove [options]
Remove one or more saved sessions.

**Options:**
- **`--session-id <session_id>`**: Remove a specific session by its session ID
- **`-n, --name <name>`**: Remove a specific session by its name
- **`-r, --regex <pattern>`**: Remove sessions matching a regex pattern
- **`--path <path>`**: Remove a specific session by its file path (legacy)

**Usage:**
```bash
# Interactive removal (prompts you to choose sessions)
goose session remove

# Remove a specific session by ID
goose session remove --session-id 20251108_3

# Remove a specific session by name
goose session remove -n my-project

# Remove all sessions starting with "project-"
goose session remove -r "project-.*"

# Remove all sessions containing "migration"
goose session remove -r ".*migration.*"
```

:::caution
Session removal is permanent and cannot be undone. goose will show which sessions will be removed and ask for confirmation before deleting.
:::

---

#### session rename [options]
Rename a saved session. If no session ID is provided, goose will prompt you to select a session interactively.

**Options:**
- **`--session-id <session_id>`**: Rename a specific session by its session ID (e.g., `20251108_3`)
- **`-n, --new-name <name>`**: The new name for the session (required)

**Usage:**
```bash
# Rename a specific session by ID
goose session rename --session-id 20251108_3 --new-name my-project

# Interactive selection (prompts you to choose a session)
goose session rename --new-name my-project
```

---

#### session export [options]
Export sessions in different formats for backup, sharing, migration, or documentation purposes.

**Options:**
- **`--session-id <session_id>`**: Export a specific session by ID
- **`-n, --name <name>`**: Export a specific session by name
- **`--path <path>`**: Export a specific session by file path (legacy)
- **`-o, --output <file>`**: Save exported content to a file (default: stdout)
- **`--format <format>`**: Output format: `markdown`, `json`, `yaml`. Default is `markdown`

**Export Formats:**
- **`json`**: Complete session backup preserving all data including conversation history, metadata, and settings
- **`yaml`**: Complete session backup in YAML format
- **`markdown`**: Default format that creates a formatted, readable version of the conversation for documentation and sharing

**Usage:**
```bash
# Interactive export
goose session export

# Export specific session as JSON for backup
goose session export -n my-session --format json -o session-backup.json

# Export specific session as readable markdown
goose session export -n my-session -o session.md

# Export to stdout in different formats
goose session export --session-id 20251108_4 --format json
goose session export -n my-session --format yaml

# Export session by path (legacy)
goose session export --path ./my-session.jsonl -o exported.md
```

---

#### session diagnostics [options]
Generate a comprehensive diagnostics JSON report for troubleshooting issues with a specific session.

**Options:**
- **`--session-id <session_id>`**: Generate diagnostics for a specific session by ID
- **`-n, --name <name>`**: Generate diagnostics for a specific session by name
- **`--path <path>`**: Generate diagnostics for a specific session by file path (legacy)
- **`-o, --output <file>`**: Save diagnostics report to a specific file path (default: `diagnostics_{session_id}.json`)

**What's included:**
- **System Information**: App version, operating system, architecture, and timestamp
- **Session Data**: Complete conversation messages and history for the specified session
- **Configuration Files**: Your [configuration files](/docs/guides/config-files) (if they exist)
- **Log Files**: Recent application logs for debugging

**Usage:**
```bash
# Generate diagnostics for a specific session by ID
goose session diagnostics --session-id 20251108_5

# Generate diagnostics for a session by name
goose session diagnostics -n my-project-session

# Save diagnostics to a custom location
goose session diagnostics --session-id 20251108_5 -o /path/to/my-diagnostics.json

# Interactive selection (prompts you to choose a session)
goose session diagnostics
```

:::warning Privacy Notice
Diagnostics reports contain your session messages and system information. If your session includes sensitive data (API keys, personal information, proprietary code), review the contents before sharing publicly.
:::

:::tip
Generate diagnostics before reporting bugs to provide technical details that help with faster resolution. The JSON file can be attached to GitHub issues or shared with support.
:::

---

### Task Execution

#### run [options]
Execute commands from an instruction file or stdin. Check out the [full guide](/docs/guides/running-tasks) for more info.

**Input Options:**
- **`-i, --instructions <FILE>`**: Path to instruction file containing commands. Use `-` for stdin
- **`-t, --text <TEXT>`**: Input text to provide to goose directly
- **`--system <TEXT>`**: Provide additional system instructions to customize the agent's behavior
- **`--recipe <RECIPE_FILE_NAME> <OPTIONS>`**: Load a custom recipe in current session
- **`--params <KEY=VALUE>`**: Key-value parameters to pass to the recipe file. Can be specified multiple times
- **`--sub-recipe <RECIPE>`**: Specify sub-recipes to include alongside the main recipe. Can be specified multiple times

**Session Options:**
- **`-s, --interactive`**: Continue in interactive mode after processing initial input
- **`-n, --name <name>`**: Name for this run session (e.g. `daily-tasks`)
- **`-r, --resume`**: Resume from a previous run
- **`--path <PATH>`**: Path for this run session (e.g. `./playground.jsonl`). Used for legacy file-based session storage.
- **`--container <container_id>`**: Run extensions [inside a Docker container](/docs/tutorials/goose-in-docker#running-extensions-in-docker-containers).
- **`--no-session`**: Run goose commands without creating or storing a session file

**Extension Options:**
- **`--with-extension <COMMAND>`**: Add stdio extensions (can be used multiple times)
- **`--with-streamable-http-extension <URL>`**: Add remote extensions over Streamable HTTP (can be used multiple times)
- **`--with-builtin <name>`**: Add builtin extensions by name (e.g., 'developer' or multiple: 'developer,github')

**Control Options:**
- **`--debug`**: Output complete tool responses, detailed parameter values, and full file paths
- **`--max-tool-repetitions <NUMBER>`**: Maximum number of times the same tool can be called consecutively with identical parameters. Helps prevent infinite loops
- **`--max-turns <NUMBER>`**: Maximum number of turns allowed without user input (default: 1000)
- **`--explain`**: Show a recipe's title, description, and parameters
- **`--render-recipe`**: Print the rendered recipe instead of running it
- **`-q, --quiet`**: Quiet mode. Suppress non-response output, printing only the model response to stdout
- **`--output-format <FORMAT>`**: Output format (`text`, `json`, or `stream-json`). Default is `text`. Use JSON structured output for automation and scripting: `json` for results after completion, `stream-json` for events as they occur
- **`--provider`**: Specify the provider to use for this session (overrides environment variable)
- **`--model`**: Specify the model to use for this session (overrides environment variable)

**Usage:**
```bash
# Run from instruction file
goose run --instructions plan.md

# Load a recipe with a prompt that goose executes and then exits  
goose run --recipe recipe.yaml

# Load a recipe and stay in an interactive session
goose run --recipe recipe.yaml --interactive

# Load a recipe in debug mode
goose run --recipe recipe.yaml --debug

# Show recipe details
goose run --recipe recipe.yaml --explain

# Run a recipe with parameters
goose run --recipe recipe.yaml --params environment=production --params region=us-west-2

# Run instructions from a file without session storage
goose run --no-session -i instructions.txt

# Run with a specified provider and model
goose run --provider anthropic --model claude-4-sonnet -t "initial prompt"

# Run with limited turns before prompting user
goose run --recipe recipe.yaml --max-turns 10
```

---

#### recipe
Used to validate recipe files, manage recipe sharing, list available recipes, and open recipes in goose desktop.

**Commands:**
- **`deeplink <RECIPE_NAME>`**: Generate a shareable link for a recipe file
  - **`-p, --param <KEY=VALUE>`**: Pre-fill recipe parameter (can be specified multiple times)
- **`list [OPTIONS]`**: List all available recipes from local directories and configured GitHub repositories
  - **`--format <FORMAT>`**: Output format (`text` or `json`). Default is `text`
  - **`-v, --verbose`**: Show verbose information including recipe titles and full file paths
- **`open <RECIPE_NAME>`**: Open a recipe file directly in goose desktop
  - **`-p, --param <KEY=VALUE>`**: Pre-fill recipe parameter (can be specified multiple times)
- **`validate <RECIPE_NAME>`**: Validate a recipe file

**Usage:**
```bash
# Generate a shareable link
goose recipe deeplink my-recipe.yaml

# Generate a deeplink and provide parameter values
goose recipe deeplink my-recipe.yaml -p environment=production -p region=us-west-2

# List all available recipes
goose recipe list

# List recipes with detailed information
goose recipe list --verbose

# List recipes in JSON format for automation
goose recipe list --format json

# Open a recipe in goose desktop
goose recipe open my-recipe.yaml

# Open a recipe by name
goose recipe open my-recipe

# Open a recipe and provide parameter value
goose recipe open my-recipe --param name=myproject

# Validate a recipe file
goose recipe validate my-recipe.yaml

# Get help about recipe commands
goose recipe help
```

---

#### plugin
Install and update git-backed plugins that provide skills or other Open Plugins components.

**Commands:**
- **`install [OPTIONS] <URL>`**: Install a plugin from a git repository URL
  - **`--auto-update`**: Automatically check for updates before plugin skills are loaded
- **`update <NAME>`**: Update an installed git-backed plugin by name

**Usage:**
```bash
# Install a plugin from a git repository
goose plugin install https://github.com/example/my-goose-plugin.git

# Install a plugin and enable automatic update checks
goose plugin install --auto-update https://github.com/example/my-goose-plugin.git

# Update an installed plugin manually
goose plugin update my-plugin
```

Installed plugins are stored under `~/.agents/plugins/<plugin-name>/`. For more about plugin-provided skills, hooks, and update behavior, see the [Plugins guide](/docs/guides/context-engineering/plugins).

---

#### skills
List skills available to the goose agent.

**Commands:**
- **`list`**: List installed and discoverable skills, including token counts and source locations

**Usage:**
```bash
goose skills list
```

---

#### local-models
Search, download, list, and delete local inference models.

:::info
This command is available in goose builds that include local inference support.
:::

**Commands:**
- **`search <QUERY>`**: Search Hugging Face for compatible GGUF and MLX models
  - **`-l, --limit <NUMBER>`**: Maximum number of results to show. Defaults to `10`
- **`download <SPEC>`**: Download and register a model from a search result, such as `user/repo:Q4_K_M`
- **`list`**: List downloaded local models
- **`delete <ID>`**: Delete a downloaded local model

**Alias:** `lm`

**Usage:**
```bash
# Search for local models
goose local-models search qwen --limit 5

# Download a model from a search result
goose local-models download 'user/repo:Q4_K_M'

# List downloaded models
goose local-models list

# Delete a downloaded model
goose local-models delete user/repo:Q4_K_M
```

---

#### schedule
Automate recipes by running them on a [schedule](/docs/guides/recipes/session-recipes.md#schedule-recipe).

**Commands:**
- `add <OPTIONS>`: Create a new scheduled job. Copies the current version of the recipe to `~/.local/share/goose/scheduled_recipes`
- `list`: View all scheduled jobs
- `remove`: Delete a scheduled job
- `sessions`: List sessions created by a scheduled recipe
- `run-now`: Run a scheduled recipe immediately
- `cron-help`: Show cron expression examples and help

**Options:**
- `--schedule-id <NAME>`: A unique ID for the scheduled job (e.g. `daily-report`)
- `--cron "* * * * * *"`: Specifies when a job should run using a [cron expression](https://en.wikipedia.org/wiki/Cron#Cron_expression)
- `--recipe-source <PATH>`: Path to the recipe YAML file
- `-l, --limit <NUMBER>`: Max number of sessions to display when using the `sessions` command

**Usage:**
```bash
goose schedule <COMMAND>

# Add a new scheduled recipe which runs every day at 9 AM
goose schedule add --schedule-id daily-report --cron "0 0 9 * * *" --recipe-source ./recipes/daily-report.yaml

# List all scheduled jobs
goose schedule list

# List the 10 most recent goose sessions created by a scheduled job
goose schedule sessions --schedule-id daily-report -l 10

# Run a recipe immediately
goose schedule run-now --schedule-id daily-report

# Remove a scheduled job
goose schedule remove --schedule-id daily-report
```

---

#### mcp
Run an enabled MCP server specified by `<name>` (e.g. `'Google Drive'`).

**Usage:**
```bash
goose mcp <name>
```

---

#### acp
Run goose as an Agent Client Protocol (ACP) agent server over stdio. This enables goose to work with ACP-compatible clients like Zed.

ACP is an emerging protocol specification that standardizes communication between AI agents and client applications, making it easier for clients to integrate with various AI agents.

**Options:**
- **`--enable-scheduler`**: Enable scheduled recipe execution. Disabled by default.

**Usage:**
```bash
goose acp
```

The Hydra fork also accepts `--no-platform-tools` to disable implicit extension
selection while retaining explicitly requested builtins and client-supplied MCP
servers. The same selection policy applies to new and explicitly loaded sessions.
Repeated `--delegate-profile NAME=PATH` binds deployment-owned roles on `acp`
and `serve`. Delegates use native foreground parallel execution: pending siblings
run concurrently while the parent waits, with no nested delegation. See the
fork's `CUSTOM_DISTROS.md` for the profile contract.

The Hydra fork optionally exposes the same live ACP server over HTTP while
retaining stdio:

```bash
GOOSE_SERVER__SECRET_KEY='a-long-random-secret' \
goose acp --http-listen 127.0.0.1:3284
```

`GOOSE_ACP_HTTP_LISTEN` supplies the address when `--http-listen` is omitted.
Use an IP address and port (bracket IPv6 addresses). Without either setting,
no HTTP listener or secret is required. The listener serves `/acp` and Streamable
HTTP MCP at `/mcp`, using the existing `X-Secret-Key` authentication. This option
does not configure TLS. Both bound endpoints are printed on stderr; stdout
remains ACP protocol data. Standalone `goose serve` retains its existing routes.

MCP accepts absent Origin or origins allowed by the existing goose loopback/file
policy. Its native host validation retains loopback defaults. Optionally set
`GOOSE_ACP_HTTP_MCP_ALLOWED_HOSTS` to a JSON array of extra host authorities,
for example `["management.example:8768", "[2001:db8::1]:8768"]`. Entries are
trimmed; explicit ports must be decimal `u16` values. A host without a port uses
native matching across ports. Empty extras retain validation. Invalid supplied
configuration fails before bind or stdin consumption; the setting is ignored
when HTTP is disabled.

Legacy MCP transport sessions have no idle-expiry deadline, including while a
management call is pending. Clients should explicitly close those sessions when
finished; serving-owner shutdown also cancels them. Initialization retains its
native timeout. Both `/acp` and `/mcp` limit each complete serialized HTTP request
body to 16 MiB. Larger bodies receive HTTP 413 before operation dispatch.

The management MCP exposes exactly these tools, each requiring native `sessionId`:

| Tool | Native operation |
| --- | --- |
| `session_status` | Control state |
| `session_pause` | Request cooperative pause |
| `session_resume` | Resume healthy paused execution |
| `session_set_response_breakpoint` | Configure model-response holds |
| `context_messages_list` | Body-free stored metadata |
| `context_message_read` | Complete selected native message |
| `context_instructions_read` | Persisted instruction values |
| `context_edit` | Atomic paused editing |
| `context_compact` | Paused whole-context compaction |
| `context_recalculate` | Selected-source summary recalculation |

Inputs and results use the existing ACP objects described below. Native operation
failures return MCP `isError` results with structured `{"error": <ACP error>}`,
preserving the native code, message and data. Ordinary typed argument errors use
the MCP SDK's diagnostics; edit envelope/content diagnostics remain body-free.
Initialization and tool listing create no attachment, history load or provider
activation. These tools are external controls and are absent from the model's
extension catalog.

The transports share native sessions and running operations. Ordinary ACP
methods retain their attachment semantics. Stdio completion ends the process;
an external disconnect leaves stdio running. A serving failure exits nonzero
without waiting for open input or HTTP peers, and makes no graceful-drainage
guarantee.

Actual observing-future abandonment before native admission retains the native
skip behavior. Network loss or MCP cancellation alone does not guarantee that
the observing future is dropped or admission prevented. Admitted mutations keep
their service-owned settlement. Serving-owner exit cancels the owned MCP transport;
process exit adds no mutation-drain guarantee.

The fork provides three private control requests on either ACP transport:

```text
_goose/unstable/session/control/status
_goose/unstable/session/control/pause
_goose/unstable/session/control/resume
```

Each takes `{"sessionId":"native-session-id"}` and returns `sessionId`,
`phase`, `activeRunId`, `heldInput`, `detail`, `pauseAfterResponse` and nullable
`responseReferences`. They address only sessions
already owned by the live runtime; they do not load history, attach a client
or start tools. Pause returns immediately. Poll status until `phase` is
`paused`; `running` permits execution even when idle, and `pausing` means
work or settlement is outstanding.
An earlier native operation may have returned a failure; its diagnostic still
reaches the conversational caller. Pause acknowledges settled execution rather
than certifying that every preceding operation succeeded.

Pause finishes the admitted native step, its effects and hooks, and its
foreground delegate group before blocking another step. Pending approval/form
responses remain accepted, but their waits delay acknowledgement. New steers
are rejected while pause is requested; accepted steers keep their native run
lifetime. New ordinary prompts refuse while management pause is requested,
including during context editing, compaction or recalculation. ACP returns Invalid
Request; explicitly resubmit after resume. Resume releases existing execution,
not rejected input, and idle resume starts no model request. The compatibility
`heldInput` field is always `false`. Decisions and internal execution waits retain
their native behavior. Cancellation remains available, and finalization must
settle before pause can be acknowledged again.

Initial pause or health refusal occurs before opening the session or registering
and publishing a run. It neither sets nor clears an activity indicator. A pause
requested during admitted ACP preparation can instead cause a later refusal at
native input admission: that request clears its own registered/published run
without saving input or running submission hooks. Duplicate-run and Live
refusals preserve the incumbent run. Other operational errors retain their native
classification.
Cancellation before run publication also emits no clearing indicator. If an
attached session loses this connection's attachment or runtime control before
admission, the request returns `session released; retry the operation` without
creating replacement control state.

Native ordinary input validates stored session metadata on first use before
creating runtime control state; a missing session returns the storage diagnostic.
Scheduler, gateway and CLI callers receive the same native pause refusal. Existing
automatic/manual compaction and non-prompt waiting admission are unchanged.

A child task panic, missing terminal outcome or abandoned admitted work leaves
an incomplete-settlement diagnostic. Preparation is admitted before session
opening and lifetime waits, so dropping it can latch this condition even before
input is saved. Other triggers include a dropped prompt or steer hook, abrupt
conversational transport loss, and close/release during execution.
Such a session refuses all ordinary execution, pause acknowledgement and resume
until the process is replaced. A returned parent error can also cause this refusal
if it abandons a still-running foreground delegate. Cancellation while merely
waiting for admission and an ordinarily failed child with completed cleanup do
not cause that refusal.
Cooperative cancellation uses native settlement. Explicit close/release during a
turn can end it before native cancellation outcomes are written, leaving
unanswered requests pending. Closing an HTTP request or SSE subscription alone
does not terminate the logical ACP connection; explicit
termination can abandon admitted work. Pause is process-local and never resumes
automatically on disconnection. It excludes background naming and display labels;
live voice and requested pause mutually refuse.

`_goose/unstable/session/control/response_breakpoint` takes required `sessionId`
and Boolean `enabled`, rejects unknown fields, and returns the same control state.
The MCP equivalent is `session_set_response_breakpoint`. Default is disabled.
Establish idle live ownership before arming for the first prompt; configuration
does not load or activate a session. A healthy idle session or acknowledged pause
accepts configuration; executing, settling, mutating or live-voice sessions refuse.
Armed idle sessions resist eviction and retain their control across close/reload.
Arming and live voice mutually refuse. Mode and receipts are process-local.

When armed, each ordinary parent inference requests pause after its complete
application is persisted, before subsequent tool checks, hooks, approval
registration, tool effects or Stop/retry processing. Existing delegate settlement
still precedes acknowledgement. The original prompt/run stays open.
`responseReferences` lists every committed append occurrence from that inference
application, in order, including multi-message or error/empty-response records;
it excludes delegate drainage and finalization. These are mutable storage
occurrences, not snapshots or native message IDs. Incomplete settlement hides them.

Wait for acknowledged `paused` state with a receipt **or original prompt
completion**. After observing a run start, its disappearance also ends the wait;
an initial null `activeRunId` is not completion. Inspect/edit through the existing
context operations. Removing the complete receipt permits eligible regeneration;
edited tool calls still pass ordinary native hooks and approval. Notifications
already streamed are not retracted, and native streamed stop-reason handling is
unchanged. Background naming/label inference is outside this breakpoint.

Disabling preserves the current pause and receipt. Successful resume clears the
receipt and wakes execution. Resume targets the current hold: after a lost reply,
inspect status and its receipt before deciding whether another resume is intended,
because repeating it can release a newer hold. Completion, returned error or
cancellation clears the receipt and machine capability knowledge while leaving
requested pause intact.
Read the original prompt result, then resume before submitting another prompt.
A known unsupported machine refuses enabling synchronously without changing its
prompt; unresolved provider capability is checked during preparation, including
rebuilds after approval answers. A refusal can follow saved input, submission hooks
or an already-submitted approval. Providers managing hidden context
are unsupported. Disable or correct the provider before explicit resubmission;
configuration adds no automatic retry or undo of input, usage or external effects.

Stored context inspection uses three additional private requests:

| Method | Parameters | Result |
| --- | --- | --- |
| `_goose/unstable/session/context/messages/list` | `sessionId`, optional `after` and `limit` | Ordered metadata and nullable `nextCursor` |
| `_goose/unstable/session/context/messages/read` | `sessionId`, `reference` | Occurrence reference, order and complete native `message` |
| `_goose/unstable/session/context/instructions/read` | `sessionId` | Nullable `systemPromptOverride` and ordered `systemPromptExtras` entries (`key`, `text`) |

These reads address stored sessions, including children, without loading a live
session, attaching a connection, preparing providers or running hooks/inference.
They require neither pause nor existing live ownership. Inspection does not
activate a session for ordinary conversational requests.

For HTTP, consume the SSE GET stream for the target `sessionId` using the same
`Acp-Connection-Id`. If supplied on POST, `Acp-Session-Id` must match
`params.sessionId`. Replies for a child do not arrive on the parent's stream;
opening the child's stream does not load or attach that stored session.

Listing defaults to 50 occurrences; explicit limits must be 1–100. Omitted or
null `after` starts the first page; omitted or null `limit` uses the default.
Pass `nextCursor` as `after` to continue. A null cursor marks the end. Listings
preserve hidden occurrences and content-block order, reporting visibility,
native markers and structural tool/action identities without bodies, arguments,
results or arbitrary metadata. The compaction-summary flag recognizes the native
marker and legacy continuation patterns; it provides no compaction lineage or
execution-state inference.
The limit bounds occurrences, not response bytes.

Compaction records `metadata.operations.compaction.lineage` on the new summary.
Its `kind` is `proactive`, `reactive`, `manual` or `toolPair`; `inputs`
contains the ordered occurrence references projected into the successful
summarizer attempt, and `summary` identifies the inserted summary occurrence.
Inputs follow native visibility and audience projection. Whole-history compaction
also excludes turn-context messages and tool responses removed on retries.
The note does not freeze source contents or record failed attempts. Selected
native-message reads expose it; body-free listings remain unchanged.
Copies, imports and destructive replacement remove lineage while retaining
summary content, recognition markers and unrelated notes. In-place archived
summaries keep their notes. Usage recording and context estimation remain
separate from the atomic visibility/output/lineage write. Tool-pair summaries use
the same recognition flag; the stored-context inspection interface is unchanged.
Each completed pair group commits atomically, with the native append timestamp
clamp. Cancelling a later group preserves buffered completed groups; failed or
interrupted groups create no note. Earlier commits survive a later effect's
failure. Pair compaction
adds no usage record, history replacement or live-message notification.

When tool-pair summarization is enabled, the context report groups pair summaries
under "Conversation summary". With multiple summary messages, it shows per-message
entries instead of a section breakdown.

References are decimal storage-row identities scoped to the selected session.
They survive append, in-place updates and reopening the same database. Deletion
or destructive replacement invalidates them; they are not portable between
databases. Separate reads do not promise an immutable view. Persisted order is
distinct from creation time; mixed old/new writers on the migrated database are
unsupported.

An undecodable occurrence fails the whole page with an internal error identifying
its reference without echoing its body. A caller may explicitly supply that
reference as `after` to inspect later occurrences; no row is skipped automatically.

Explicit message reads return complete decoded native content and metadata,
not original SQLite JSON or an exact provider request. Generated clients validate
the response envelope while preserving the native message as an opaque value.
Instruction reads return persisted values, preserving empty text and extras
insertion order; they do not assemble an effective system prompt. Closing a
client request does not guarantee cancellation of its server handler.

Atomic editing uses `_goose/unstable/session/context/edit` on either transport.
It requires an already-owned, healthy session with acknowledged pause; it does
not load or attach a session. The request has `sessionId`, required `operations`
and optional complete `instructions`. Supply at least one operation or an
instruction replacement. New request, operation, message and instruction
envelopes reject unknown fields.

| `op` | Required fields | Optional anchor |
| --- | --- | --- |
| `insert` | `message` | `before` |
| `replace` | `reference`, `message` | — |
| `remove` | `reference` | — |
| `move` | `reference` | `before` |

A message requires exactly `role` (`user` or `assistant`), native `content`,
`userVisible` and `agentVisible`. Callers cannot supply top-level message IDs,
timestamps or runtime metadata. Instructions require `systemPromptOverride`
(string or null) and ordered `systemPromptExtras` entries (`key`, `text`);
keys must be unique. Omission keeps instructions; `instructions: null` is
invalid. An empty override differs from null.

Operations run sequentially in one transaction. Omitted/null `before` appends;
anchors belong to the same session. Removed references cease to be usable in
the batch. Self-moves succeed unchanged, and repeated inserts before an anchor
retain request order. There are no aliases for inserted rows. The result is
`{sessionId, results: [{reference}, ...]}` in operation order, including removed
references. Inspect afterward for final order and bodies. Retained references,
native IDs, timestamps, runtime metadata and compaction lineage survive edits;
inserts receive fresh native identities and append-clamped server timestamps.

Changed/new tool requests lose `goose.executable`; unchanged requests retain the
native decision regardless of the supplied value. Changed/new or newly exposed
unchecked calls require explicit retirement of relevant stale confirmation
requests **and responses** in the same batch. Retiring approval records clears
corresponding retained decisions and live cache entries. Pure request moves
preserve decisions; approval artifacts leaving native scope retire them.
An unanswered call without authorization cannot acquire retained approval records
from the opposite side of the previous native execution boundary. Refusal names
those stale occurrences; a legitimate current prompt can remain. Cleanup checks
use the normalized decision after any approval retirement in the same batch.
When combining older turns with reused call IDs, the management client must
remove obsolete confirmation requests and answers. The edit helper does not
reconstruct approval ownership across earlier history merges. Retained
`AlwaysAllow`/`AlwaysDeny` answers keep their native meaning, including saved
command decisions; tool availability does not prevent those decision updates.
Tool results remain intact unless explicitly edited. The client owns replay
decisions and removal of results, but removal does not guarantee replay or
restore expired advertised-tool evidence. Native availability can answer "not
available" without hooks or execution, including for a changed reopened call.
Resume uses native hooks and approval for eligible unchecked calls; edits themselves
run neither tools, hooks nor inference. Structurally valid history can still be
non-runnable.

During an admitted edit, status is `pausing` with an edit detail; resume refuses
without clearing pause. Observer loss before admission skips the edit; afterward
the process-owned task finishes storage and cache settlement. Inspect a lost
result before retrying, after establishing that the operation has settled.
Independent reads are not a completion fence. Confirmed rollback preserves healthy pause. Unknown
settlement or abandoned admitted ownership latches incomplete settlement until
process replacement. Cancellation finalization and close wait for the edit;
success leaves pause requested. One trusted management client sequences explicit
load/reconfiguration after edit completion, including after a lost response. Editing
does not recalculate summaries, roll back external effects or provide immutable
reads.

Two private ACP requests expose native paused summarization:

```text
_goose/unstable/session/context/compact
_goose/unstable/session/context/recalculate
```

Both require `sessionId`. Recalculation also requires `reference` and an
`inputReferences` array in source order. Its optional `summaryType` is
`conversation` or `toolPair`; omission or null selects native determination.
An empty input array reaches native eligibility checks. Unknown request fields
are rejected. Both return `sessionId`, the canonical summary `reference` and
the actual successful `inputReferences`, which can differ after native retries.
Inspect the result using the stored-message read request.

Typed decoding precedes native admission. The session must already be owned,
healthy and acknowledged paused; these handlers never open or attach it.
Control refusal precedes storage/reference validation. Invalid reference syntax
or duplicate inputs is Invalid Parameters; missing stored resources are Resource
Not Found with the native resource URI when known. Control, pending-work,
provider-owned-context, source-eligibility and target/layout refusals are Invalid
Request. Provider, corruption, unusable generated output and publication failures
are Internal Error. Invalid Request does not imply that no call was billed:
retry-to-empty source refusal follows recording the completed call's usage.
Unknown publication
settlement stays Internal Error even when its cause is a missing resource; its
data retains the primary cause and any independent cleanup diagnostic.

Native ownership can outlive the last ACP attachment: a requested pause can
retain its control after `session/close`. A later explicit management request
can recreate provider resources and incur usage. Closing an attachment does
not revoke that retained management ownership. Finish management before the
final close when resource release is intended.

The native service `compact_stored_context` supports whole-context
compaction at an acknowledged healthy pause. It uses native automatic-style
summary, continuation, task-copy and turn-context preservation. Open internal
tool calls refuse compaction in the native kickoff scope, or the whole history
when no kickoff exists. Pending foreground delegates use native scheduling's
full-history query. Externally executed requests do not block this check;
providers owning hidden effective context refuse the operation.

Status reports `pausing` with `context compaction in progress` while the
process-owned operation settles. Resume refuses, and close and cancellation
finalization wait. Observer loss before admission skips work; afterward the
operation finishes. Success returns the new summary occurrence and actual
ordered summarizer input references, leaves pause requested and retains
confirmation caches. It runs no ordinary agent step, hooks or tools.
Session opening and confirmation submission wait for the operation, including
its provider call, under the existing lifetime/submission locks.
Connection cleanup detaches sessions sequentially; an admitted operation can
also delay detaching that connection's other sessions until it settles.

Billable summarization usage is recorded independently before publication.
The summary, visibility changes and prepared retained-context usage publish in
one transaction. Confirmed rollback preserves healthy pause and the billable
record; unknown publication settlement or abandoned ownership retains incomplete
settlement until process replacement.

The native service `recalculate_stored_summary` replaces one recognized
stored summary using explicitly selected occurrence references in caller order.
It shares paused admission and settlement with whole-context compaction; status
reports `summary recalculation in progress`. Only the target is rewritten; other
selected sources remain unchanged, and the agent remains paused. Archived sources
are eligible, while turn-context and content-audience exclusions still apply.
Initially empty projected conversation selections refuse before inference;
if native retries remove every source, recalculation refuses after recording the
completed call's billable usage, preserving the previous summary and healthy pause.
Whole-context empty compaction and native retry filtering are unchanged.
The target may itself be selected, yielding a mutable self-reference in lineage.
The receipt lists only inputs used by
the successful summarization attempt, including after native retry filtering.

Valid stored lineage determines the algorithm; exact native continuation text
identifies legacy conversation summaries. An explicit `summaryType` resolves
otherwise unknown marked summaries, but cannot override known evidence or make
an ordinary message eligible. Tool-pair recalculation requires two whole messages
covering the same nonempty projected request/response ID set, including parallel
siblings. Audience-filtered empty responses remain valid.

Recalculation supports nonempty text summaries, preserving an exact terminal
native continuation when present. Unsigned thinking is ignored in stored targets;
signed/redacted thinking and other non-text target content refuse. Generated
thinking, including signed or redacted blocks, is excluded from the replacement.
Generated output still requires exactly one nonblank Text block and no other
content kinds besides thinking.
Eligibility is retained from the raw native response before structured rendering;
refusal follows billable usage recording.
Ambiguous continuation layouts also refuse. Pending tool/delegate records remain
intact, so recalculation does not use whole-compaction's pending-work gates.
The target retains its occurrence reference, native identity, order, timestamps,
visibility, summary marker and unknown metadata. Only content, lineage's known
fields, and session retained-context usage/activity change. Recorded input
references remain mutable occurrence references rather than frozen source copies.
The billable call is recorded before output-shape validation and publication;
an unusable generated result or confirmed rollback retains healthy pause and its
billable record.
Retained-context usage is a message-only estimate, excluding system prompt and
tool schemas. Tool-pair billing uses provider counters, which may be absent;
native recording then contributes zero for those missing counters.

On resume, native continuation can infer on the copied task before delivering
an already accepted queued steer. Compaction does not complete the owning run
or change its ACP attachment. One trusted management client owns sequencing
and safe repetition after a lost response. These source interfaces do not select
or deploy a fork; installed delivery remains a separate gate.

:::info
This command is automatically invoked by ACP-compatible clients and is not typically run directly by users. The client manages the lifecycle of the `goose acp` process. See [Set up goose in Zed](/docs/guides/zed) for an editor setup example, or [Build an app with goose](/docs/gdk/acp) to create your own client.
:::

:::warning Unattended environments
goose uses the system keyring by default. On macOS, reading a credential may display a Keychain authorization prompt. If your ACP client runs goose without a user available to respond, keyring access can block indefinitely.

Disable keyring access for that process and provide provider credentials through environment variables:

```bash
GOOSE_DISABLE_KEYRING=1 OPENAI_API_KEY='...' goose acp
```
:::

---

#### serve [options]
Start goose as an Agent Client Protocol (ACP) server over HTTP and WebSocket.

**Options:**
- **`--host <HOST>`**: Host to bind to. Defaults to `127.0.0.1`
- **`--port <PORT>`**: Port to listen on. Defaults to `3284`
- **`--with-builtin <NAME>`**: Enable built-in extensions by name. Can be passed multiple times or as a comma-separated list. Defaults to `developer` when omitted.
- **`--no-platform-tools`**: Use only explicitly selected extensions and client-supplied MCP servers.
- **`--dangerously-unauthenticated`**: Run without ACP authentication. Use only for local trusted clients.
- **`--enable-scheduler`**: Enable scheduled recipe execution. Disabled by default.

**Usage:**
```bash
# Set a secret before starting the server
export GOOSE_SERVER__SECRET_KEY=$(openssl rand -hex 32)

# Start the ACP server on localhost:3284
goose serve

# Bind to a different host and port
goose serve --host 0.0.0.0 --port 3284

# Start with specific built-in extensions
goose serve --with-builtin developer,memory
```

:::warning
`goose serve` requires `GOOSE_SERVER__SECRET_KEY` unless you pass `--dangerously-unauthenticated`. Only use `--dangerously-unauthenticated` with local trusted clients.
:::

---

### Terminal Integration

#### term
Set up and use terminal-integrated sessions. Terminal integration gives each shell a persistent goose session through `AGENT_SESSION_ID`, and can create the `@goose` and `@g` aliases.

**Commands:**
- **`init <SHELL>`** - Print the shell integration script for `bash`, `zsh`, `fish`, `nu`, or `powershell`
- **`run <PROMPT...>`** - Send a prompt to the terminal-integrated session
- **`info`** - Print compact session information for shell prompt integration

**Options:**
- **`-n, --name <NAME>`** - Set the terminal session name when running `init`
- **`--default`** - Ask goose to handle unknown commands in supported shells

**Usage:**
```bash
# Set up zsh integration
eval "$(goose term init zsh)"

# Set up zsh integration and ask goose about unknown commands
eval "$(goose term init zsh --default)"

# Set up nushell integration
let init = ($nu.cache-dir | path join "goose-term-init.nu")
goose term init nu | save --force $init
source $init

# Send a prompt to the current terminal session
goose term run why did the last command fail

# Print session info for prompt integration
goose term info
```

---

#### @goose / @g
Ask goose questions directly from your shell prompt, with command history included in the context. These aliases are created by `goose term init` when you set up [terminal integration](/docs/guides/terminal-integration.md).

**Examples:**
```bash
# Ask questions with command history context
@goose create a python script to process these files
@goose create a PR description summarizing these changes
@g how do I fix these permission denied errors?
```

---

## Interactive Session Features

### Slash Commands

Once you're in an interactive session (via `goose session` or `goose run --interactive`), you can use these slash commands. All commands support tab completion. Press `/ + <Tab>` to cycle through available commands.

**Available Commands:**
- **`/?` or `/help`** - Display the help menu
- **`/builtin <names>`** - Add builtin extensions by name (comma-separated)
- **`/clear`** - Clear the current chat history
- **`/exit` or `/quit`** - Exit the session
- **`/extension <command>`** - Add a stdio extension (format: ENV1=val1 command args...)
- **`/mode <name>`** - Set the goose mode to use ('auto', 'approve', 'chat', 'smart_approve')
- **`/model [name]`** - Show the current model, or switch models for this session while keeping the same provider
- **`/model --provider <name> [model]`** - Switch to a different provider, optionally specifying a model
- **`/prompt <n> [--info] [key=value...]`** - Get prompt info or execute a prompt
- **`/prompts [--extension <name>]`** - List all available prompts, optionally filtered by extension
- **`/compact`** - Compact and summarize the current conversation to reduce context length while preserving key information
- **`/r`** - Toggle full tool output display (show complete tool parameters without truncation)
- **`/skills [<name>...]`** - List available skills, or load one or more skills by name
- **`/status`** - Show the current session ID, model, provider, mode, and token usage. Use the ID to resume the same session in another client, or with `goose session --resume --session-id <session_id>` in the CLI.
- **`/t`** - Toggle between `light`, `dark`, and `ansi` themes. [More info](#themes).
- **`/t <name>`** - Set theme directly (light, dark, ansi)

**Examples:**
```bash
# List all prompts from the developer extension
/prompts --extension developer

# Switch to approve mode
/mode approve

# Add a builtin extension during the session
/builtin developer

# Clear the current conversation history
/clear
```
You can also create [custom slash commands for running recipes](/docs/guides/context-engineering/slash-commands) in goose Desktop or the CLI. 

---

### Themes

The `/t` command controls the syntax highlighting theme for markdown content in goose CLI responses. This affects the styles used for headers, code blocks, bold/italic text, and other markdown elements in the response output.

**Commands:**
- `/t` - Cycles through themes: `light` → `dark` → `ansi` → `light`
- `/t light` - Sets `light` theme (subtle light colors)
- `/t dark` - Sets `dark` theme (subtle darker colors)
- `/t ansi` - Sets `ansi` theme (most visually distinct option with brighter colors)

**Configuration:**
- The default theme is `dark`
- The theme setting is saved to the [configuration file](/docs/guides/config-files) as `GOOSE_CLI_THEME` and persists between sessions
- The saved configuration can be overridden for the session using the `GOOSE_CLI_THEME` [environment variable](/docs/guides/environment-variables#session-management)

**Custom Syntax Highlighting:**

You can customize the underlying syntax highlighting theme used for code blocks by setting:
- `GOOSE_CLI_LIGHT_THEME` - Theme used when in light mode (default: "GitHub")
- `GOOSE_CLI_DARK_THEME` - Theme used when in dark mode (default: "zenburn")

These accept any [bat theme name](https://github.com/sharkdp/bat#adding-new-themes). Popular options include "Dracula", "Nord", "Solarized (light)", "Solarized (dark)", "OneHalfDark", and "Monokai Extended". Run `bat --list-themes` to see all available themes.

:::info
Syntax highlighting styles only affect the font, not the overall terminal interface. The `light` and `dark` themes have subtle differences in font color and weight.

The goose CLI theme is independent from the goose Desktop theme.
:::

**Examples:**
```bash
# Set ANSI theme for the session via environment variable
export GOOSE_CLI_THEME=ansi
goose session --name use-custom-theme

# Toggle theme during a session
/t

# Set the light theme during a session
/t light
```

---

## Navigation and Controls

### Keyboard Shortcuts

**Session Control:**
- **`Ctrl+C`** - Clear the current line if text is entered, interrupt the current request if processing, or exit the session if line is empty
- **`Ctrl+J`** - Add a newline. Can customize the character via `GOOSE_CLI_NEWLINE_KEY` in the [config file](/docs/guides/config-files) (e.g. `GOOSE_CLI_NEWLINE_KEY: n`) or as an [environment variable](/docs/guides/environment-variables#session-management). Avoid "c" and common terminal shortcuts like "r", "w", "z".

**Navigation:**
- **`Cmd+Up/Down arrows`** - Navigate through command history
- **`Ctrl+R`** - Interactive command history search (reverse search). [More info](#command-history-search).

---

### External Editor Mode

For composing longer prompts or working with complex code snippets, you can configure goose to use your preferred text editor instead of CLI input. This replaces the standard CLI input and keyboard shortcuts for the entire session.

**How it works:**
1. goose opens your configured editor with a template file
2. Type your prompt after the `# Your prompt:` heading (conversation history is shown below for context)
3. Save the file and close/exit the editor to send your prompt to goose
4. goose processes your prompt and reopens the editor with the response added to the conversation history
5. Repeat steps 2-4 for each message in the conversation

You can use any editor that accepts a file path argument, such as vim, nano, emacs, and VS Code.

**Configuration:**

<Tabs>
  <TabItem value="envvar" label="Environment Variable" default>

  Applies to the current session only.

  ```bash
  # For terminal editors like vim or nano
  export GOOSE_PROMPT_EDITOR=vim

  # Or for GUI editors like VS Code (use --wait flag)
  export GOOSE_PROMPT_EDITOR="code --wait"
  ```

  </TabItem>
  <TabItem value="config" label="Config File">

  Persists across all sessions unless overridden by the environment variable.
  
  1. Navigate to the goose [configuration file](/docs/guides/config-files). For example, navigate to `~/.config/goose/config.yaml` on macOS.
  2. Add `GOOSE_PROMPT_EDITOR` and set it to your preferred editor:
  
  ```yaml
  # For terminal editors like vim or nano
  GOOSE_PROMPT_EDITOR: vim

  # Or for GUI editors like VS Code (use --wait flag)
  GOOSE_PROMPT_EDITOR: code --wait
  ```

  </TabItem>
</Tabs>

**Using GUI Editors:**

GUI editors require a `--wait` or equivalent flag to ensure goose waits for you to finish editing before continuing. Without this flag, the editor opens but goose immediately proceeds as if you're done. Terminal editors like vim and nano don't need this flag.

---

### Command History Search

The `Ctrl+R` shortcut provides interactive search through your stored CLI [command history](/docs/guides/logs#command-history). This feature makes it easy to find and reuse recent commands without retyping them. When you type a search term, goose searches backwards through your history for matches.

**How it works:**
1. Press `Ctrl+R` in your goose CLI session
2. Type a search term
3. Navigate through the results using:
   - `Ctrl+R` to cycle backwards through earlier matches
   - `Ctrl+S` to cycle forward through newer matches
4. Press `Return` (or `Enter`) to run the found command, or `Esc` to cancel

For example, instead of retyping this long command:

```
analyze the performance issues in the sales database queries and suggest optimizations
```

Use the `"sales database"` or `"optimization"` search term to find and rerun it.

**Search tips:**
- **Distinctive terms work best**: Choose unique words or phrases to help filter the results
- **Partial matches and multiple words are supported**: You can search for phrases like `"gith"` and `"run the unit test"`
