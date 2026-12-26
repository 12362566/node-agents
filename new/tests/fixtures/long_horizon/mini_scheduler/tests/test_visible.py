from src.mini_scheduler import validate_tasks, schedule


def test_empty_schedule():
    assert schedule([], {}) == []


def test_single_task():
    tasks = [{"id": "a", "priority": 1, "duration": 1, "deps": [], "resources": {}}]
    assert schedule(tasks, {}) == [["a"]]


def test_dependency_order():
    tasks = [
        {"id": "a", "priority": 1, "duration": 1, "deps": [], "resources": {}},
        {"id": "b", "priority": 2, "duration": 1, "deps": ["a"], "resources": {}},
    ]
    assert schedule(tasks, {}) == [["a"], ["b"]]


def test_resource_capacity():
    tasks = [
        {"id": "a", "priority": 2, "duration": 1, "deps": [], "resources": {"cpu": 1}},
        {"id": "b", "priority": 1, "duration": 1, "deps": [], "resources": {"cpu": 1}},
    ]
    assert schedule(tasks, {"cpu": 1}) == [["a"], ["b"]]
