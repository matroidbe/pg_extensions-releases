# pg_ortools

Constraint optimization using the HiGHS MIP solver directly in PostgreSQL, with async solving via background worker.

## Overview

pg_ortools brings optimization capabilities to PostgreSQL, allowing you to define and solve optimization problems using SQL. It uses the [HiGHS](https://highs.dev/) solver via the [good_lp](https://crates.io/crates/good_lp) Rust abstraction — no Python, no external dependencies.

Solving runs asynchronously in a background worker so it never blocks database connections. For quick problems or testing, a synchronous mode is also available.

## Installation

```bash
cargo pgrx install -p pg_ortools --pg-config /usr/lib/postgresql/16/bin/pg_config
```

Then in PostgreSQL:

```sql
CREATE EXTENSION pg_ortools;
```

No Python environment, no venv, no pip packages needed.

## Quick Start

```sql
-- Create a problem
SELECT pgortools.create_problem('example');

-- Add variables
SELECT pgortools.add_int_var('example', 'x', 0, 100);
SELECT pgortools.add_int_var('example', 'y', 0, 100);

-- Add constraints
SELECT pgortools.add_constraint('example', 'x + y <= 150');

-- Set objective
SELECT pgortools.maximize('example', '2*x + 3*y');

-- Solve asynchronously (returns job_id)
SELECT pgortools.solve('example');
-- Returns: 1

-- Check status
SELECT * FROM pgortools.solve_status(1);

-- Or listen for notifications
LISTEN pgortools_solve;

-- Get result after completion
SELECT pgortools.get_solution('example');
```

### Synchronous Mode

For quick problems or testing:

```sql
SELECT pgortools.solve_sync('example');
-- Returns: {"status": "OPTIMAL", "method": "optimal", "objective": 450.0, "values": {"x": 0, "y": 100}}
```

### Greedy Mode

Returns the first feasible solution without optimizing. Much faster — useful for simulation and feasibility checks:

```sql
SELECT pgortools.solve_greedy('example');
-- Returns: {"status": "FEASIBLE", "method": "greedy", "objective": ..., "values": {...}}
```

The greedy solver uses the same problem definition and constraints. The difference is it accepts any feasible solution instead of searching for the optimal one. Use `solve_sync` when you need the best answer, `solve_greedy` when you need a quick answer.

## Models as text

A problem over tables is easiest to write, and to read back, in the model language. Sets are
SQL queries; everything else ranges over their rows.

```sql
SELECT pgortools.create_model($$
model roster(week_start date) {
  set employee = sql { SELECT id, hourly_rate FROM hr.employee WHERE active }
  set shift    = sql { SELECT id, hours FROM hr.shift
                       WHERE day >= $week_start AND day < $week_start + 7 }
  set can_work = sql { SELECT e.id AS employee, s.id AS shift
                       FROM hr.employee e JOIN hr.shift s ON s.skill = ANY (e.skills) }

  var works[employee, shift] in can_work: bool

  constraint staffed:    for s in shift:    exactly_one(e in employee: works[e, s])
  constraint max_shifts: for e in employee: sum(s in shift: works[e, s]) <= 5

  minimize wages: sum(e in employee, s in shift: e.hourly_rate * s.hours * works[e, s])
}
$$);

-- Sizes, ignored rows and which solvers take it, without solving
SELECT pgortools.explain_model('roster', '{"week_start": "2026-03-02"}');

-- The plan comes back as rows
SELECT p.* FROM pgortools.solve_model('roster', '{"week_start": "2026-03-02"}') r,
  jsonb_to_recordset(r->'plan'->'works') AS p(employee int, shift int);
```

`solve_model_text(source, params)` solves a model without storing it. When no plan exists, the
result names the constraints that clash. The whole language is in
[design/pg_ortools/model.md](../../design/pg_ortools/model.md#the-dsl).

Tasks in time are `interval`s. `start()` and `end()` read when one runs, and `running(...)`
limits how many run at once:

```
interval run[s in step]: s.minutes within s.earliest .. 480
constraint cooks: for w in station: running(s in step where s.station = w.id: run[s]) <= w.cooks
constraint order: for f in follows: end(run[f.first]) <= start(run[f.next])
```

### Changing a plan in use

Someone is ill on Tuesday. A `replan` block says what the plan is now, what may no longer
move and what a change costs, so that the new plan disturbs as few people as it can:

```sql
SELECT pgortools.create_replan($$
replan this_week for roster {
  current works = sql { SELECT employee, shift FROM hr.roster }
  freeze works in sql { SELECT r.employee, r.shift FROM hr.roster r
                        JOIN hr.shift s ON s.id = r.shift WHERE s.day <= current_date }
  change cost 50 per works
  limit changes <= 10
}
$$);

SELECT c.* FROM pgortools.replan_model('this_week', '{"week_start": "2026-03-02"}') r,
  jsonb_to_recordset(r->'changes') AS c(action text, employee int, shift int, reason text);
```

Nothing is applied. Apply the changes in your own transaction: lock the plan's rows, call
`pgortools.check_proposal(proposal_id)`, which fails when the plan has changed since, and write.

## Async Workflow

The recommended workflow uses the background worker:

```sql
-- 1. Submit a solve job
SELECT pgortools.solve('my_problem');  -- returns job_id (e.g., 42)

-- 2. Poll for status
SELECT * FROM pgortools.solve_status(42);
-- job_id | problem_name | state    | progress | current_step    | ...
-- 42     | my_problem   | solving  | 0.5      | Building model  | ...

-- 3. Or listen for completion notifications
LISTEN pgortools_solve;
-- Notification payload: {"job_id": 42, "state": "completed", "problem": "my_problem"}

-- 4. Cancel if needed
SELECT pgortools.cancel_solve(42);

-- 5. Get result
SELECT pgortools.get_solution('my_problem');
```

## Functions

### Problem Management

- `pgortools.create_problem(name)` - Create a new optimization problem
- `pgortools.drop_problem(name)` - Delete a problem and all its data

### Variables

- `pgortools.add_int_var(problem, name, min, max)` - Add an integer variable
- `pgortools.add_bool_var(problem, name)` - Add a boolean variable

### Constraints

- `pgortools.add_constraint(problem, expression)` - Add a constraint

Supported constraint syntax:
```sql
-- Arithmetic comparisons
'x + y <= 100'
'2*x - y >= 10'
'x == y'
'x = y'         -- same as ==

-- Variable bounds
'x >= 0'
'y <= 50'
```

**Note:** `!=` is not supported (MIP solver limitation). Use alternative formulations instead.

### Objectives

- `pgortools.maximize(problem, expression)` - Maximize an expression
- `pgortools.minimize(problem, expression)` - Minimize an expression

### Solving

- `pgortools.solve(problem)` - Submit async solve job, returns job_id (bigint)
- `pgortools.solve_sync(problem)` - Solve synchronously, returns optimal JSONB result
- `pgortools.solve_greedy(problem)` - Solve synchronously, returns first feasible solution (fast)
- `pgortools.solve_local(problem, algorithm, time_limit_seconds)` - Solve with local search: a good plan, without proof
- `pgortools.solve_auto(problem, time_limit_seconds)` - MIP, or local search from `pg_ortools.auto_threshold` yes/no variables
- `pgortools.solve_with_strategy(problem, strategy, time_limit_seconds)` - Async, with the solver named
- `pgortools.solve_status(job_id)` - Get job status as a table row
- `pgortools.cancel_solve(job_id)` - Cancel a queued or running job
- `pgortools.get_solution(problem)` - Get the most recent solution

### Models

- `pgortools.create_model(source)` - Store a model, or a new version of it; returns the version
- `pgortools.solve_model(name, params, solver, time_limit)` - Solve the newest version, returns the plan as JSONB
- `pgortools.explain_model(name, params)` - What the model becomes with today's data
- `pgortools.solve_model_text(source, params, solver, time_limit)`, `pgortools.explain_model_text(source, params)` - The same without storing
- `pgortools.solve_model_async(name, params, solver, time_limit)`, `pgortools.solve_model_text_async(...)` - Solve in the background worker, returns a job id
- `pgortools.model_result(job_id)` - The result of a background solve, null while it runs
- `pgortools.create_replan(source)` - Store how a model's plan may change
- `pgortools.replan_model(replan, params, solver, time_limit)` - Solve from the plan in use, returns the changes as a proposal
- `pgortools.check_proposal(proposal_id)` - Fail when the plan is no longer the one the proposal was made from
- `pgortools.drop_model(name)` - Delete a model with its versions, replans and solutions

### Declarative API

- `pgortools.solve_assignment(problem, resources_table, name_col, group_col, cost_col, targets_table, target_col, group_per_target, objective)` - Solve assignment problems from tables (async, returns job_id)
- `pgortools.parse_assignment(solution)` - Parse solution JSONB into rows

## Declarative API Example

For common assignment problems:

```sql
-- Create data tables
CREATE TABLE consultants (name TEXT, role TEXT, hourly_rate INT);
CREATE TABLE projects (name TEXT);

INSERT INTO consultants VALUES
    ('Alice', 'Junior', 50), ('Bob', 'Junior', 55),
    ('Dave', 'Medior', 80), ('Eve', 'Medior', 85),
    ('Grace', 'Senior', 120), ('Henry', 'Senior', 125);

INSERT INTO projects VALUES ('Alpha'), ('Beta');

-- Solve: assign consultants to projects, 1 of each role per project
SELECT pgortools.solve_assignment(
    'team_staffing',
    'consultants', 'name', 'role', 'hourly_rate',
    'projects', 'name',
    1,
    'minimize'
);

-- After job completes, get and parse the solution
SELECT * FROM pgortools.parse_assignment(
    pgortools.get_solution('team_staffing')
) WHERE assigned = true;
```

## Configuration

```sql
-- Solver time limit (seconds, default: 300)
SET pg_ortools.solver_time_limit = 600;
```

The following settings require a PostgreSQL restart:

```sql
-- Enable/disable background worker (default: true)
-- Set in postgresql.conf:
-- pg_ortools.solver_worker_enabled = true

-- Job polling interval in milliseconds (default: 1000)
-- pg_ortools.solver_poll_interval = 1000

-- Database for worker connection (default: 'postgres')
-- pg_ortools.solver_database = 'mydb'
```

## Solution Format

The `solve_sync()` and `get_solution()` functions return JSONB:

```json
{
  "status": "OPTIMAL",
  "objective": 450.0,
  "values": {
    "x": 0,
    "y": 100
  }
}
```

Status values:
- `OPTIMAL` - Proven: no better solution exists
- `FEASIBLE` - Satisfies every rule; a better one may exist
- `INFEASIBLE` - Proven: no solution exists
- `UNBOUNDED` - The objective can improve without end
- `UNKNOWN` - Stopped before any solution was found

Every solution is checked against all rules before it is returned.

## Scheduling (CP-SAT)

Beyond linear MIP, pg_ortools has a constraint-programming engine for **scheduling**:
interval variables on shared resources with no-overlap / capacity, precedence, and a
wait-minimisation objective. It uses lazy clause generation (the pure-Rust
[Pumpkin](https://github.com/ConSol-Lab/Pumpkin) solver), so it scales on scheduling where a
time-indexed MIP would not. It is part of the default build (the `cpsat` cargo feature, on by
default); a build with `--no-default-features` must add it back, e.g.
`--no-default-features --features pg17,cpsat`.

| Function | Description |
|----------|-------------|
| `add_interval_var(problem, name, duration, earliest_start, latest_end)` | An operation occupying `[start, start+duration)`. |
| `add_resource(problem, name, capacity)` | A station; `capacity = 1` ⇒ no overlap. |
| `add_demand(problem, resource, interval, demand=1)` | Put an interval on a resource. |
| `add_precedence(problem, before, after, gap=0)` | `end[before] + gap ≤ start[after]` (FIFO, grill→plate). |
| `minimize_wait(problem, after, before, weight=1)` | Minimise `weight · (start[after] − end[before])`. |
| `solve_cp_sync(problem)` | Solve inline; returns `{status, objective, intervals:{name:{start,end}}}`. Bounded by `solver_time_limit` and responds to `statement_timeout` / cancel. |
| `solve_cp(problem, time_limit_seconds=NULL)` | Solve asynchronously via the background worker; returns a job_id (poll `solve_status`, read `get_solution`). `NULL` uses `solver_time_limit`. `cancel_solve(job_id)` stops it mid-search. |

CP scheduling proves optimality by search, which on a hard instance can run
effectively forever. Both entry points are therefore **time-bounded** — they
return the best schedule found so far (`status = FEASIBLE`) when the budget is
hit — and **cancellable**: `statement_timeout` / query-cancel stop a
`solve_cp_sync`, and `cancel_solve(job_id)` stops a running `solve_cp` within a
fraction of a second.

```sql
-- Kitchen: two tickets, one grill + one pass, grill→plate, don't let the plate sit
SELECT pgortools.create_problem('dinner_rush');
SELECT pgortools.add_interval_var('dinner_rush', 't1_grill', 8, 0, 60);
SELECT pgortools.add_interval_var('dinner_rush', 't1_plate', 2, 0, 60);
SELECT pgortools.add_resource('dinner_rush', 'grill', 1);
SELECT pgortools.add_demand('dinner_rush', 'grill', 't1_grill', 1);
SELECT pgortools.add_precedence('dinner_rush', 't1_grill', 't1_plate', 0);
SELECT pgortools.minimize_wait('dinner_rush', 't1_plate', 't1_grill', 1);
SELECT pgortools.solve_cp_sync('dinner_rush');
```

See [design/pg_ortools/cpsat-engine.md](../../design/pg_ortools/cpsat-engine.md) for the full design.

## Dependencies

- PostgreSQL 14, 15, 16, or 17
- Rust (build time only)
- No Python, no external runtime dependencies
- CP-SAT scheduling (`cpsat` feature, on by default): pure-Rust Pumpkin solver — still no external runtime

## License

Matroid Source Available License
