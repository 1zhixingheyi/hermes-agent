"""Task 2 测试：safe_json_parse（内联自 hma_utils.json_utils）。"""

import pytest

from cli_agents._json import safe_json_parse


def test_parse_plain_json_object():
    assert safe_json_parse('{"a": 1}') == {"a": 1}


def test_parse_plain_json_array():
    assert safe_json_parse("[1, 2, 3]") == [1, 2, 3]


def test_parse_markdown_fenced_json_with_lang():
    raw = "```json\n{\"b\": 2}\n```"
    assert safe_json_parse(raw) == {"b": 2}


def test_parse_markdown_fenced_json_no_lang():
    raw = "```\n{\"c\": 3}\n```"
    assert safe_json_parse(raw) == {"c": 3}


def test_parse_invalid_raises():
    with pytest.raises(Exception):
        safe_json_parse("not json at all {{{")


def test_parse_strips_whitespace():
    assert safe_json_parse('  {"a": 1}\n') == {"a": 1}
