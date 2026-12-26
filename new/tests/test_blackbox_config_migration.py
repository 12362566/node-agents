"""离线验证配置迁移：只使用映射、临时文件和进程环境。"""
from pathlib import Path
from typing import Any

import pytest

from config import CompressionConfig, Config, LLMConfig


@pytest.fixture
def config_file(tmp_path: Path) -> Path:
    path = tmp_path / "settings.toml"
    path.write_text(
        '[llm]\nname = "toml-model"\nbase_url = "https://example.invalid/v1"\n'
        'timeout = 90\n[compression]\ntrigger = "75%"\n'
        '[container]\nnetwork = false\nmax_processes = 16\n',
        encoding="utf-8",
    )
    return path


def test_load_resolves_each_field_by_precedence(config_file: Path) -> None:
    config = Config.load(
        path=config_file,
        parameters={"llm": {"name": "explicit-model", "timeout": 60}},
        environ={"AGENT_LLM_NAME": "env-model", "AGENT_LLM_TIMEOUT": "invalid-but-overridden",
                 "AGENT_COMPRESSION_TRIGGER": "60000"},
    )

    assert config.llm.name == "explicit-model"
    assert config.llm.timeout == 60
    assert config.llm.base_url == "https://example.invalid/v1"
    assert config.llm.max_tokens is None
    assert config.compression.trigger == 60000
    assert config.compression.count_mode == "estimate"
    assert config.container.network is False
    assert config.container.max_processes == 16
    assert config.arrange.max_concurrent == 4


def test_load_uses_system_environment_only_when_no_mapping_is_given(
    config_file: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("AGENT_LLM_TIMEOUT", "31.5")
    assert Config.load(path=config_file).llm.timeout == 31.5
    from_file = Config.load(path=config_file, environ={})
    assert from_file.llm.timeout == 90
    assert from_file.compression.trigger == "75%"


@pytest.mark.parametrize("source", ["parameters", "environ", "toml"])
def test_load_accepts_but_does_not_display_credentials(source: str, config_file: Path) -> None:
    secret = "example-secret-not-a-real-key"
    kwargs: dict[str, Any] = {"path": config_file, "environ": {}}
    if source == "parameters":
        kwargs["parameters"] = {"llm": {"api_key": secret}}
    elif source == "environ":
        kwargs["environ"] = {"AGENT_LLM_API_KEY": secret}
    else:
        text = config_file.read_text(encoding="utf-8")
        config_file.write_text(text.replace("[llm]\n", f'[llm]\napi_key = "{secret}"\n'), encoding="utf-8")
    config = Config.load(**kwargs)

    assert config.llm.api_key == secret
    assert secret not in repr(config)


def test_explicit_false_and_none_override_lower_sources(config_file: Path) -> None:
    config = Config.load(
        path=config_file,
        parameters={"llm": {"max_tokens": None}, "container": {"network": False}},
        environ={"AGENT_LLM_MAX_TOKENS": "100000", "AGENT_CONTAINER_NETWORK": "true"},
    )
    assert config.llm.max_tokens is None
    assert config.container.network is False


@pytest.mark.parametrize(("key", "value"), [
    ("AGENT_ARRANGE_MAX_CONCURRENT", "0"),
    ("AGENT_COMPRESSION_COUNT_MODE", "unknown"),
    ("AGENT_COMPRESSION_TRIGGER", "12.5"),
    ("AGENT_CONTAINER_NETWORK", "maybe"),
    ("AGENT_CONTAINER_MAX_PROCESSES", "-1"),
    ("AGENT_LLM_MAX_TOKENS", "-1"),
    ("AGENT_LLM_TIMEOUT", "inf"),
    ("AGENT_LLM_PARALLEL_TOOL_CALLS", "maybe"),
])
def test_load_reports_invalid_environment_value_with_its_key(
    key: str, value: str, config_file: Path,
) -> None:
    with pytest.raises(ValueError, match=key):
        Config.load(path=config_file, environ={key: value})


@pytest.mark.parametrize("trigger", [True, 0, -2, 0.8, "0%", "101%", "80", "nan%"])
def test_validate_rejects_invalid_compression_trigger(trigger: Any) -> None:
    config = Config(
        llm=LLMConfig(name="local", base_url="https://example.invalid/v1"),
        compression=CompressionConfig(trigger=trigger),
    )
    with pytest.raises(ValueError, match=r"compression.trigger"):
        config.validate()


def test_load_rejects_removed_compression_field(config_file: Path) -> None:
    with pytest.raises(ValueError, match=r"compression.trigger_ratio"):
        Config.load(path=config_file, parameters={"compression": {"trigger_ratio": 0.8}}, environ={})


@pytest.mark.parametrize("filename", ["settings.toml", "config.toml"])
def test_load_does_not_discover_toml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, filename: str) -> None:
    (tmp_path / filename).write_text('[llm]\nname = "local"\nbase_url = "https://example.invalid/v1"\n', encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ValueError, match=r"llm.name"):
        Config.load(environ={"PENTEST_LLM_NAME": "legacy-model"})


def test_load_names_missing_base_url() -> None:
    with pytest.raises(ValueError, match=r"llm.base_url"):
        Config.load(parameters={"llm": {"name": "local"}}, environ={})


def test_load_default_compression_trigger_without_external_values() -> None:
    config = Config.load(parameters={"llm": {"name": "local", "base_url": "https://example.invalid/v1"}}, environ={})
    assert config.compression.trigger == "80%"
    assert config.llm.api_key == ""


def test_load_names_non_table_section(tmp_path: Path) -> None:
    path = tmp_path / "settings.toml"
    path.write_text('llm = "not-a-table"\n', encoding="utf-8")
    with pytest.raises(ValueError, match=r"llm"):
        Config.load(path=path, environ={})


def test_load_keeps_percentage_trigger_as_text(config_file: Path) -> None:
    config = Config.load(path=config_file, environ={"AGENT_COMPRESSION_TRIGGER": "82.5%"})
    assert config.compression.trigger == "82.5%"


def test_load_parallel_tool_calls_by_parameters_environment_and_default() -> None:
    explicit = Config.load(
        parameters={"llm": {"name": "m", "base_url": "u", "parallel_tool_calls": False}}, environ={},
    )
    assert explicit.llm.parallel_tool_calls is False
    from_env = Config.load(
        parameters={"llm": {"name": "m", "base_url": "u"}},
        environ={"AGENT_LLM_PARALLEL_TOOL_CALLS": "true"},
    )
    assert from_env.llm.parallel_tool_calls is True
    default = Config.load(parameters={"llm": {"name": "m", "base_url": "u"}}, environ={})
    assert default.llm.parallel_tool_calls is None


def test_load_rejects_non_boolean_parallel_tool_calls() -> None:
    with pytest.raises(ValueError, match=r"llm.parallel_tool_calls"):
        Config.load(
            parameters={"llm": {"name": "m", "base_url": "u", "parallel_tool_calls": "yes"}},
            environ={},
        )


def test_model_repr_does_not_display_its_api_key() -> None:
    from llm import Model

    secret = "example-model-test-key"
    model = Model("local", "https://example.invalid/v1", secret)
    assert model.api_key == secret
    assert secret not in repr(model)
