# Daimonion

**Your command center for every AI tool. Frictionless. Entirely yours.**

Work in Claude Code, Codex or Grok, or all three at once. What one learns, they all know.

Daimonion runs on your own server and plugs into the AI tools you already use, so they share one memory, follow one set of rules and speak with one character. It holds your assistant: the tools are where it shows up. It keeps working between sessions, and it never asks you to change how you work.

- **Frictionless.** You change nothing about how you work. It captures each session as it happens and briefs the next one before you type.
- **Autonomous.** It works between sessions: distilling what was said into memory, writing summaries, raising questions, sending your morning briefing and reminders.
- **Flexible.** Any host, any model provider, your rules, your character sheet. Swap a tool or a model and the assistant stays the same.
- **Without limits.** It runs on your server with your data in plain Postgres. No plans, no caps, no lock-in. It grows by adding hosts and capabilities, not by upgrading a subscription.

[daimonion.dev](https://daimonion.dev) · [how the memory works](https://daimonion.dev/memory) · [roadmap](https://daimonion.dev/releases)

In active development towards v1.

## The idea

Every AI tool is building its own memory, and each one works only inside that tool. Daimonion puts the memory somewhere you own and lets every tool share it.

```mermaid
flowchart LR
    subgraph machine["Your machine"]
        hosts["Hosts<br/>Claude Code, Codex, Grok Build"]
        adapter["Host adapter<br/>hooks, outbox, offline copy"]
        hosts --- adapter
    end
    subgraph server["Your server"]
        kernel["Kernel<br/>tools, hook API, jobs, dashboard"]
        db[("Postgres<br/>personal | work")]
        kernel --> db
    end
    cloud["Tools-only hosts<br/>Grok Bot"]
    provider["Model provider<br/>of your choice"]
    hosts ==>|"tools"| kernel
    adapter ==>|"what was said"| kernel
    cloud ==>|"tools"| kernel
    kernel -->|"sanitised text"| provider
```

- **Host**: an AI tool that brings the model, such as Claude Code or Codex.
- **Host adapter**: a small package per host, on your machine. It installs hooks that hand each session to the kernel as it happens, and keeps working when the server is unreachable.
- **Kernel**: one always-running Python service on your server. It owns memory, rules and persona. Hosts never write to memory directly.
- **Namespace**: `personal`, and optionally `work`. Each is its own database with its own login. Nothing crosses between them.

## Design decisions

These are the choices that shaped the design, with the reason for each.

| Decision | Why |
|---|---|
| **Models propose, the kernel applies.** Every job returns proposed changes (add, replace, retire, ask the owner). Only the kernel's own code checks and writes them. | A bad model run then produces refused proposals, never a damaged memory. It also means the jobs can be as agentic as you like. |
| **Observations and memories are separate.** What was said is kept as it arrived. Memories are distilled on top and link back to the exact turns they came from. | Any memory can answer "why do you think this?", and a better consolidation can be re-run over the same observations later. |
| **A correction never overwrites.** It adds a new memory that points at the one it replaces. | History is kept, and a wrong correction can be undone. |
| **A session can withdraw a memory but not delete it.** Deletion is confirmed by the owner, outside any model's reach. | Text a model reads can carry instructions. Nothing a model can be talked into should be irreversible. |
| **No model can change a rule.** Rules are set by the owner on the command line or in the dashboard. | The same reason: the protections must not be removable by the thing they constrain. |
| **A hard wall between personal and work.** Two databases, two logins, separate backups and traces. | A wall enforced by the database is one you do not have to trust the application to keep. |
| **Secrets never reach the server.** The adapter replaces keys and tokens on your machine before anything is captured. | A memory service should not double as a password store, and a key that was never stored cannot leak. |
| **Personal data is stored in full and sanitised only on the way out.** Names and addresses become stable placeholders before text goes to a model provider, and are restored when the answer returns. | The memory stays useful to you, and the provider sees `[PERSON_3]`, not a name. |
| **Tool rules are checked on your machine.** The adapter keeps a local copy and refuses a matching tool call with a reason in your words. | No network call per tool, and the rules still hold when the server is down. |
| **Postgres, built by hand, no third-party memory service.** | One system to run, back up and move, with the vector search in the same place as everything else. |

## What v1 does

- **Capture**: whole sessions, at the end of every turn, through each host's hooks.
- **Consolidation**: at once for an explicit note, after two quiet minutes for a session, and nightly across sessions.
- **Getting it back**: a handover at the start of every session, recall on request (at most eight results, and nothing when nothing is close), automatic lookup per message, and a morning briefing.
- **Tools for the host's model**: `recall`, `fetch`, `digest`, `collect`, `rules`, `remember`, `correct`, `forget`, `remind`, `choose_side`, plus `handover` and `report` for hosts that have no hooks.
- **Rules**: tool rules, per-namespace settings, "never remember" topics, and grants for anything the kernel sends outside its own database.
- **A dashboard and a chat** with the kernel itself, reachable only from your own devices.
- **Hosts**: Claude Code and Codex, the tools that share their set-up, and Grok Bot as a tools-only host.

After v1, the kernel learns to route work between your assistants.

## Running what exists today

So far the kernel has two tools, `remember` and `recall`, Claude Code gets a handover at the start of every session, and every Claude Code session is captured as it happens: a note saved in one host can be recalled in another, what was noted in a project is in front of the next session there before you type, and you can read any session back, turn by turn. You need Docker.

1. Copy `.env.example` to `.env` and fill in the passwords and the owner key.
2. Start Postgres and the kernel:
   ```sh
   docker compose up -d --build --wait
   ```
   Compose lets a variable exported in your shell win over `.env`, so start it from a shell with no `DAIMONION_…` variables set.
3. Create a token for this machine. It is shown once.
   ```sh
   docker compose run --rm setup token create my-laptop
   ```
4. Connect each host to `http://localhost:8787/mcp` with that token.

**Claude Code**

```sh
claude mcp add --transport http daimonion http://localhost:8787/mcp \
  --header "Authorization: Bearer <your token>"
```

**Codex**, in `~/.codex/config.toml`:

```toml
[mcp_servers.daimonion]
url = "http://localhost:8787/mcp"
http_headers = { Authorization = "Bearer <your token>" }
```

Write the token into the file itself. Codex also offers `bearer_token_env_var`, but its tool servers are started by a background process that outlives your terminal, so a variable you export later never reaches it and the server shows as failed. Keep the file readable by you alone (`chmod 600`).

To check, tell one host "use daimonion to remember that …", then ask the other. `/mcp` in either host shows whether the server is connected.

### The handover in Claude Code

The host adapter lives in its own repository, [daimonion-adapters](https://github.com/alxhdd/daimonion-adapters), and is installed on the machine you work on, not where the kernel runs. It connects Claude Code for you, in place of the hand-written entry above, and adds a hook that runs when a session starts. The hook tells the kernel which repository the session is in and puts the answer in front of the model: your standing instructions, your preferences, and that project's open proposals, decisions and facts.

```sh
export DAIMONION_TOKEN=<your token>        # in your shell profile, so every session has it
uv tool install git+https://github.com/alxhdd/daimonion-adapters
daimonion-adapter install claude-code
```

`daimonion-adapter remove claude-code` takes out exactly what install added. If you already added a `daimonion` entry by hand, remove it first (`claude mcp remove daimonion`): install will not overwrite an entry it did not write.

A project is one repository, known by its git remote address, or by its folder when it has no remote. Nothing is written into the repository. A memory is kept for the project it was noted in, or as general when it is about you; a preference is general unless you say otherwise.

Your standing instructions come from the character sheet, which only you can change:

```sh
docker compose run --rm setup character set --instructions "Ask before deleting anything."
```

### Captured sessions

The same install adds hooks that send what Claude Code writes about a session to the kernel: after each turn and each tool, in the background, so a session never waits for them. Nothing is copied on your machine; the adapter keeps only a note of how far the kernel has each session, and whatever could not be sent goes the next time any session starts. Subagents are kept as sessions of their own, under the session that started them.

Sessions from before the install are sent only when you ask. The command first shows how many there are and how much they hold:

```sh
daimonion-adapter send-history claude-code            # or --folder PATH, --since 2026-12-01
```

You read them back on the owner side, which is a second port (8788) that answers only to the owner key in `.env`, never to a machine's token. It is offered on the kernel's own machine only; without a key of at least 32 characters it is not opened at all.

```sh
docker compose run --rm setup projects                # then: sessions <project>, transcript <session>, output <call>
```

A transcript shows each tool call without its output; `output` fetches one. Every output is kept to start with. To keep those over 64 KB for 30 days only:

```sh
docker compose run --rm setup tool-output set --keep what-matters
```

An instance from before this needs `DAIMONION_PERSONAL_OWNER_PASSWORD` and `DAIMONION_OWNER_KEY` added to its `.env`, then `docker compose up -d --build --wait`.

## Stack

Python, Postgres with pgvector, Docker, and the Model Context Protocol for the tools. The kernel's jobs run on LangGraph and CrewAI where an agent fits, and are written by hand where prompt caching matters. Traces are emitted as OpenTelemetry and stored in the same database.

## Licence

Daimonion is source-available. Any individual may run, read and change it for themselves, including for their own work. Nobody may sell it, host it for others as a service, or build it into a product.

Built for daily use by its author and shared as is.

## Around the project

- [daimonion.dev](https://daimonion.dev): the site, with how the memory works and the roadmap
- [My portfolio](https://alxhdd.com): built by a pipeline that maintains itself
- [Things I write](https://medium.com/@alxhdd)

---

<p align="center">Built by <a href="https://alxhdd.com">Aleksandra Haddad</a>.</p>
