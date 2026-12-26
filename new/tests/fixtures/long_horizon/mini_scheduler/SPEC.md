# Mini Scheduler Specification

Implement a deterministic dependency-aware task scheduler.

A task is a mapping with:

- id: non-empty string, unique
- priority: integer >= 0
- duration: integer >= 0
- deps: list of task ids
- resources: mapping of resource name to non-negative integer amount

Required API in src/mini_scheduler.py:

- validate_tasks(tasks) -> None
- schedule(tasks, capacity) -> list[list[str]]
- critical_path(tasks) -> tuple[list[str], int]
- replan(tasks, completed, failed, capacity) -> list[list[str]]

Error class SchedulerError(code, message) with stable codes:
DUPLICATE_ID, UNKNOWN_DEP, NEGATIVE_VALUE, CYCLE, DEADLOCK, INVALID_INPUT.

schedule:
- validate input and capacity
- each batch contains tasks whose dependencies are already completed
- resource totals of a batch must not exceed capacity
- eligible tasks are considered by priority descending, then id ascending
- a task that does not fit is skipped, then lower-priority tasks are considered
- if unfinished tasks remain but no task can run, raise DEADLOCK
- empty input returns []

critical_path:
- longest dependency chain by total duration
- ties are broken by lexicographically smallest path
- return (path, total_duration)
- cycle raises CYCLE

replan:
- remove completed and failed tasks from the plan
- tasks depending directly or transitively on a failed task are blocked and omitted
- dependencies satisfied by completed tasks count as done
- completed tasks never appear in the result and are never rerun
- if the remaining tasks cannot run, raise DEADLOCK

## Validation and edge cases

- All five task keys are required; unknown keys are ignored.
- A task that is not a mapping, has an empty or non-string id, a non-integer priority or
  duration, a deps value that is not a list of strings, or a resources value that is not a
  mapping of resource names to integers is INVALID_INPUT.
- Negative priority, duration, resource amount or capacity amount is NEGATIVE_VALUE.
- capacity is a mapping of resource name to a non-negative integer amount; a task needing a
  resource with no capacity entry does not fit.
- A dependency cycle is invalid input: validate_tasks and critical_path raise CYCLE.
- An empty task list is valid, schedules to [] and has critical_path ([], 0).
- replan omits blocked tasks instead of scheduling them; DEADLOCK is raised only when a
  remaining, non-blocked task cannot run.
