"""Task 1 测试：BackendBase 抽象 + SpawnOutput 数据类。"""

from dataclasses import is_dataclass

from cli_agents.base import BackendBase, SpawnOutput


def test_spawn_output_is_dataclass_with_required_fields():
    out = SpawnOutput(run_id="r1", exit_code=0)
    assert is_dataclass(out)
    # 必填字段
    assert out.run_id == "r1"
    assert out.exit_code == 0
    # 可选字段默认值
    assert out.stdout == ""
    assert out.stderr == ""
    assert out.artifacts == []
    assert out.error is None


def test_spawn_output_accepts_all_fields():
    out = SpawnOutput(
        run_id="r2",
        exit_code=1,
        stdout="hi",
        stderr="err",
        artifacts=[{"type": "cost", "total_cost_usd": 0.2}],
        error="boom",
    )
    assert out.exit_code == 1
    assert out.artifacts[0]["total_cost_usd"] == 0.2
    assert out.error == "boom"


def test_backend_base_is_abstract():
    import abc

    assert isinstance(BackendBase, abc.ABCMeta)


def test_backend_base_cannot_instantiate_directly():
    import pytest

    with pytest.raises(TypeError):
        BackendBase()  # type: ignore[abstract]
