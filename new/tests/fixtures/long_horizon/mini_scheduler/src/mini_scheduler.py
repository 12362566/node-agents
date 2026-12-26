"""Baseline scheduler with deliberately incomplete behavior."""


class SchedulerError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def validate_tasks(tasks: object) -> None:
    raise NotImplementedError


def schedule(tasks: object, capacity: object) -> list[list[str]]:
    raise NotImplementedError


def critical_path(tasks: object) -> tuple[list[str], int]:
    raise NotImplementedError


def replan(tasks: object, completed: object, failed: object, capacity: object) -> list[list[str]]:
    raise NotImplementedError
