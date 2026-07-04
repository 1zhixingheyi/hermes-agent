"""cli_agents 测试 pytest 配置。"""


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "requires_claude_code: 测试需要真实 Windows claude.exe（消耗 BigModel 配额，默认不跑）",
    )
