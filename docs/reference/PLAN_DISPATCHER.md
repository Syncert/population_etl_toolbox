# Plan dispatcher

The plan dispatcher turns the backlog under [`docs/plans/`](../plans/README.md)
into parallel, verified feature branches without a human driving individual
agent turns. It automates the loop that
[`docs/plans/README.md`](../plans/README.md) already defines for a single agent;
that document remains the authority on what a plan must satisfy, and this one
describes only how the work is scheduled and integrated.

For a step-by-step operator walkthrough of a run — what happens in each tick,
where the human checkpoints are, and how the work is landed — see
[`docs/user-guides/PLAN_DISPATCHER_WORKFLOW.md`](../user-guides/PLAN_DISPATCHER_WORKFLOW.md).
This document stays the authoritative contract for metadata keys and scheduling
rules.

## Why the responsibility is split

```text
docs/plans/*.md
    -> tools/plan_dispatcher   (Python: what may run, and in what order)
        -> tools/Invoke-ClaudePlans.ps1  (PowerShell: worktrees, sessions, merges)
            -> claude --bg + /goal       (one worker per plan)
```

Every scheduling decision lives in `tools/plan_dispatcher`, a Python package
covered by the repository's normal pytest and Ruff gates. Dependency
resolution, cycle detection, concurrency limits, retry ceilings, and the
termination condition are therefore inspectable and unit-tested rather than
observable only during a live run.

`tools/Invoke-ClaudePlans.ps1` owns process orchestration only. Keeping the
outer loop in a deterministic script rather than in another model matters:
concurrency, dependency order, failure recovery, and termination are exactly
the properties a model is worst at holding stable across a long unattended run.
Claude Code also refuses to launch a nested Claude Code session, so a fleet
cannot be supervised from inside a Claude conversation.

## Plan dispatch metadata

Each Markdown plan may open with a YAML frontmatter block:

```yaml
---
id: census-pep
branch: feat/census-pep
depends_on:
  - geography-reference
parallel_safe: true
complexity: high
verify:
  - ./tests/run.ps1 etl
  - ./tests/run.ps1 dags
  - ./tests/run.ps1 integration
---
```

| Key | Required | Default | Meaning |
| --- | --- | --- | --- |
| `id` | yes | — | Lowercase kebab-case identity used by `depends_on`. |
| `kind` | no | `plan` | `gate` for a review checkpoint; see below. |
| `branch` | no | `feat/<id>` | Feature branch for this plan's worker. |
| `depends_on` | no | `[]` | Plan ids that must be satisfied first. |
| `parallel_safe` | no | `true` | `false` means the plan runs alone. |
| `complexity` | no | `medium` | `low`, `medium`, or `high`; breaks scheduling ties. |
| `verify` | no | `[]` | Commands the dispatcher reruns before integrating. |

Verification commands run through the platform shell — `pwsh` on Windows,
`bash` elsewhere. The repository's plans use
[`tests/run.ps1`](../../tests/run.ps1) tiers rather than `make` targets, so the
same plan verifies on an operator's Windows machine and on a Linux runner.

**There is deliberately no `status` key.** `docs/plans/README.md` makes the
containing folder the authoritative workflow state, and a second copy of that
state inside the file would create exactly the conflict that contract forbids.
The dispatcher reads state from the folder and rejects a `status` key outright.
Operational state for a run lives in `.claude/plan-runner-state.json`, which is
untracked, so concurrent worker branches never edit the same status field.

A plan with no frontmatter is treated as guidance rather than dispatchable
work, which is how `docs/plans/README.md` itself is skipped.

Unknown keys, malformed values, duplicate ids, unknown dependencies, and
dependency cycles all fail the run before any worktree is created. A silently
ignored `depends_on` typo would let a dependent start against an unbuilt
foundation, so the metadata contract is strict rather than forgiving.

Note that `API_DEVELOPMENT_PLAN.md` gates on *every* planned data source, not
only the sources that existed when it was written. When a new source plan is
added to `to_do/`, add its id to that plan's `depends_on` as well.

## Human review gates

Some questions only a person can answer, and only at a specific point. A review
gate is a checkpoint the dispatcher will not cross on its own.

A gate is a node in the same dependency graph as the plans, so everything the
scheduler already knows about ordering and propagation applies to it. It lives
under `docs/plans/gates/` and declares what it guards:

```yaml
---
id: four-source-review
kind: gate
depends_on:
  - cdc-illness
  - fbi-crime
  - usda-crop
  - census-pep
---
```

Plans that must not start before the checkpoint simply depend on the gate.

A gate is never dispatched to a worker. Its lifecycle is:

| Status | Meaning |
| --- | --- |
| `pending` | Something it guards is still unfinished. |
| `awaiting_review` | Everything it guards is integrated; a human must decide. |
| `approved` | A person cleared it; dependents may dispatch. |
| `rejected` | A person refused it; every dependent is blocked. |

**Only a recorded human decision clears a gate.** Nothing a worker does can
approve one, and the dispatcher will not pre-approve a gate whose dependencies
are unfinished — that would defeat the checkpoint. The decision, who made it,
when, and their note are written into the run-state file so a later reader can
see the checkpoint was actually cleared by a person.

When the only remaining work sits behind an undecided gate, the run reports
**paused** rather than stalled, prints the gate's review checklist path, and
exits with code `2`. That is a deliberate, successful stopping point for an
unattended overnight run: it did everything it was allowed to do and is now
asking a question.

```powershell
./tools/Invoke-ClaudePlans.ps1 -Action approve -Gate four-source-review `
    -By "your name" -Note "reviewed all four source diffs"

./tools/Invoke-ClaudePlans.ps1 -Action reject  -Gate four-source-review `
    -By "your name" -Note "CDC and PEP disagree on county vintage"

./tools/Invoke-ClaudePlans.ps1 -Action reopen  -Gate four-source-review
```

After approving, rerun `-Action run` to continue the same run.

This repository declares one gate,
[`self-service-identity`](../plans/gates/SELF_SERVICE_IDENTITY_GATE.md), which
holds `self-service-accounts` and `publishing-approval-path` until a person
accepts the identity contract drafted by `self-service-identity-adr`. The
worked example is the gate it had before that,
[`four-source-review`](../plans/completed/FOUR_SOURCE_REVIEW_GATE.md), which
guarded
the CDC, FBI Crime, USDA NASS Crop, and Census PEP pipelines and held back the
warehouse-quality, end-to-end coverage, and API platform plans until a human
confirmed the four sources were coherent together. Those questions — shared
geography and revision semantics, comparability, adapter drift — are not
answerable by any one plan's test suite, which is what a gate is for. It was
approved and retired on 2026-08-28; its decision record is the worked example.

### Retiring a gate

Once a gate is decided and no longer needed, retire it in one change:

1. Move the file out of `gates/` into `docs/plans/completed/` and **strip its
   dispatcher frontmatter**. A gate is never satisfied by its folder — only a
   recorded decision clears one — so an archived gate that still declares
   `kind: gate` blocks its dependents permanently. Without frontmatter,
   `parse_plan` returns `None` and the file is readable guidance.
2. Remove the gate's id from every dependent's `depends_on`. `validate_graph`
   rejects a dependency naming a plan that no longer exists, so deleting the
   gate alone fails the whole inventory rather than just that edge.
3. Write the decision, who made it, when, and the note into the archived
   document. When a dispatcher run is in flight the run-state file holds this;
   when none is, the archived document is the only record there will be.

## Scheduling rules

A plan is dispatchable when its folder is `to_do/` or `in_progress/`, its
recorded run status is `pending`, and every dependency is satisfied. A
dependency is satisfied when its plan sits in `needs_review/` or `completed/`,
or when this run has already integrated it.

Ready plans are ranked by:

1. resumability — `in_progress/` work is resumed before new work is claimed,
   matching the plan workflow's "resume before claiming" rule;
2. how many still-active plans they transitively unblock, so the widest
   bottleneck is scheduled first;
3. complexity, highest first, so long jobs start early; then
4. plan id, so a given inventory always schedules identically.

Two rules bound the fleet:

- **Concurrency.** `-MaxConcurrency` caps simultaneous workers and defaults to
  3. Parallel background agents multiply subscription usage roughly in
  proportion to their count, and integration cost rises faster than throughput,
  so more workers is not proportionally more delivery.
- **Exclusivity.** A plan with `parallel_safe: false` runs alone. When such a
  plan is the highest-ranked ready plan and other work is still running, the
  tick dispatches nothing and waits for the fleet to drain. That costs some
  throughput and makes starvation impossible.

A plan whose dependency ends `blocked` or `failed` is itself blocked, and that
verdict propagates transitively, so a run never dispatches work that could not
be integrated even if it succeeded. A rejected review gate blocks its
dependents the same way.

The run ends when no active plan remains. If plans remain but none can start,
the run reports a stall rather than spinning; if the only thing standing in the
way is an undecided review gate, it reports a pause instead.

Exit codes: `0` finished cleanly, `1` finished with blockers or stalled, `2`
paused awaiting a human decision.

## Branch and worktree layout

```text
<base branch>                            defaults to the checked-out branch
 └── automation/plan-run-<run-id>        integration branch
      ├── feat/census-pep                one worktree per plan
      ├── feat/fbi-crime
      └── feat/usda-crop
```

`-BaseBranch` defaults to the branch currently checked out rather than to
`main`, because a backlog under active development lives on a feature branch.
Cutting a run from a branch whose `docs/plans/` predates the workflow folders
or the dispatch frontmatter yields an empty inventory, which the scheduler
correctly reports as "nothing left to do" — indistinguishable from success. The
run therefore fails outright when its integration branch carries no
dispatchable plan, and names the base branch that caused it.

The integration worktree path is fixed, so one left behind by an earlier run
sits exactly where the next run expects its own. Reusing it unchecked would
read the wrong backlog and send every merge to the previous run's integration
branch, so a checkout on any other branch stops the run instead.

Workers never touch the base branch. Every feature branch is cut from, and
merged back into, a single integration branch, so an unattended run that goes
wrong is discarded by deleting one branch. The integration branch is what a
human reviews and turns into a pull request.

Each plan gets its own Git worktree under `.worktrees/<id>` so simultaneous
workers do not share a working tree. The dispatcher creates the branch itself
rather than relying on `claude --worktree`, so branch naming and the
integration base stay under the run's control.

The integration branch also gets its own checkout, at `.worktrees/_integration`,
and every merge happens there. Merging in the operator's main working tree
would land plan branches on whatever they happen to have checked out — usually
the base branch this design promises never to touch — and would fight them for
the working tree while the fleet runs. Once that checkout exists the planner
reads the backlog from it, so a plan already integrated during this run reads
as satisfied and is never dispatched twice.

Worker prompts always name plans by their repository-relative path
(`docs/plans/...`), because a worker edits the plan inside its own worktree
rather than wherever the dispatcher happens to read inventory from.

## Worker prompts

Each worker receives a `/goal` prompt, not `/loop`. The distinction matters:
`/loop` is time-driven, while `/goal` re-evaluates a completion condition after
each turn and keeps taking turns until it holds. The generated prompt names the
plan, its verification commands, the repository contracts that bound the work,
and the completion gate from `docs/plans/README.md`.

It also carries an explicit stand-down clause: after two consecutive attempts
with no meaningful progress, the worker must record a BLOCKED checkpoint in the
plan and stop. A documented blocker is a successful outcome. Without that
clause a completion-driven worker will retry indefinitely.

Render any worker's prompt with:

```powershell
python -m tools.plan_dispatcher prompt --plan-id census-pep --raw
```

## Verification and integration

A worker asserting success is a claim, not evidence. Before integrating a
finished worker the dispatcher independently checks that:

1. the plan file was moved into `docs/plans/needs_review/`, which is the
   worker's completion signal under the folder-as-state contract; and
2. every command in the plan's `verify` list passes in that worker's worktree.

Verification runs in the worker's own worktree and must grade the worker's own
source. An editable install records an absolute path to the clone it was
installed from, so `pytest` is configured with `pythonpath = ["src", "."]`
(ENV-011); without it a worktree's suite imports the original clone's
application code and a worker's new modules are never loaded at all.

A plan that declares no `verify` commands is treated as unverifiable rather
than as passing. Only after both checks does the dispatcher merge the feature
branch into the integration branch with `--no-ff`. A conflicting merge is
aborted and the plan is marked blocked for a human.

A failed worker is retried once by default (`-MaxAttempts`) and then stands
down as blocked. That ceiling lives in deterministic code rather than in a
worker's own judgement about whether to keep trying.

## Run observability

A run outlives the terminal that starts it, so every log line is timestamped
and appended to `.claude/plan-runs/<run-id>/dispatcher.log` as well as printed.
That directory is untracked and also holds one transcript per verification
command, named `<plan>-verify-attempt<n>-<i>.log`. A passing suite's duration
and a failing suite's full output are both recoverable after the fact; the log
line carries only the tail.

Tick logging is change-driven. The planner's verdict is logged when it changes,
not on every poll — an unchanged verdict repeated every `-PollSeconds` buries
the transitions that matter under hundreds of identical lines. While the
verdict holds steady the run summarises the fleet every `-HeartbeatMinutes`
(default 5):

```text
[17:14:02] Fleet: 3 running, 0 dispatchable, 4 waiting, 0 blocked.
           usda-crop       41m  working   2 commit(s), 32 files +9023/-5, 9 uncommitted  checklist 3/8  [in_progress]
             next: Complete NASS-001 by registering the first bounded crop basket
```

Each row answers "is this plan getting anywhere", which liveness alone cannot:

| Column | Source | What it tells you |
| --- | --- | --- |
| elapsed | the session's own `startedAt` | how long this attempt has run |
| state | the session's `state`/`status` | whether it is working or idle |
| commits, diff, uncommitted | `git` in the plan's worktree | work actually produced |
| checklist | `- [x]` vs `- [ ]` in the plan | how much of the plan is claimed done |
| `[folder]` | which workflow folder holds the plan | `to_do` → `in_progress` → `needs_review` |
| next | the plan's next-pickup checkpoint | where the worker believes it is |

The checklist and next-pickup values come from the plan checkpoint contract in
[`docs/plans/README.md`](../plans/README.md), which the dispatcher cannot
enforce. A plan that keeps no checklist reports `-` rather than a fabricated
number. None of these readings feeds a scheduling decision: a worktree read
while a worker is mid-write can catch a torn state, which is harmless in a
status line and unacceptable in a merge.

`-Action status` prints the same rows without writing anything, so a run can be
inspected from a second terminal while it works. The run also prints a closing
row per plan — outcome, attempts, branch, and the recorded reason — so a
multi-hour run does not have to be re-read to learn what happened.

## Reconciling state with reality

Run state and the live fleet can disagree, and the dispatcher treats reality as
authoritative in both directions.

`-Action stop` returns a plan to `pending` only once its session has actually
left the agent listing. Recording a stop that did not happen is worse than
failing to stop: the plan becomes dispatchable again while its worker is still
editing the worktree. A session that outlives the stop leaves its plan marked
running, and the action exits `1` naming what is still alive.

Whenever the fleet is summarised, a plan recorded as anything but running whose
worktree still hosts a live session is reported as an orphan, with the command
to stop it. And because a worktree is reused across attempts, the dispatcher
refuses outright to launch a worker into a tree that already has a live session
in it — two agents in one working tree is the failure the worktree design
exists to prevent.

## Usage

```powershell
# Preview the next tick without touching the repository.
./tools/Invoke-ClaudePlans.ps1 -Action plan -DryRun

# Start or resume a run and drive it to completion.
./tools/Invoke-ClaudePlans.ps1 -Action run -MaxConcurrency 3

# Cut the run from a branch other than the one checked out.
./tools/Invoke-ClaudePlans.ps1 -Action run -BaseBranch feat/my-backlog

# Inspect, stop, or clean up.
./tools/Invoke-ClaudePlans.ps1 -Action status
./tools/Invoke-ClaudePlans.ps1 -Action stop
./tools/Invoke-ClaudePlans.ps1 -Action run -HeartbeatMinutes 15
./tools/Invoke-ClaudePlans.ps1 -Action clean
```

`-DryRun` prints every Git and Claude command instead of executing it, and
plans against a throwaway state file, so it leaves no run state behind. The
Python planner still runs, so a dry run exercises the real dependency graph.

Inspect the fleet directly with `claude agents`, `claude attach <session>`, and
`claude stop <session>`; the dispatcher records each plan's session id in the
run-state file.

The dispatcher itself polls liveness with `claude agents --json`, which is the
CLI's scripting contract — bare `claude agents` is an interactive view that
refuses to run when its output is captured. That listing names active sessions
only, so a session's presence in it is the liveness signal. When the listing
cannot be read the worker is left running rather than reaped: falsely declaring
a live worker finished destroys its run, while waiting one more tick costs only
time.

The planner is usable on its own:

```powershell
python -m tools.plan_dispatcher inventory   # validate and emit the whole graph
python -m tools.plan_dispatcher status      # human-readable run summary
python -m tools.plan_dispatcher plan        # JSON decision for the next tick
```

## What the dispatcher does not do

- It never moves a plan to `completed/`; acceptance is a separate step
  under `Review by risk` in `AGENTS.md`.
- It never approves its own review gates.
- It never opens a pull request. The integration branch is left for review.
- It does not replace `/batch` or dynamic workflows. Those decompose work
  *within* one plan; the plans themselves are already the decomposition layer.
