"""Claude 5.x request compatibility (dbxmetagen.llm_compat)."""

import types
from unittest.mock import MagicMock, patch

import pytest

from dbxmetagen import llm_compat as lc


@pytest.fixture(autouse=True)
def _reset():
    lc._reset_for_tests()
    lc._compat_classes.clear()
    yield
    lc._reset_for_tests()
    lc._compat_classes.clear()


class TestNameRules:
    @pytest.mark.parametrize("ep", [
        "databricks-claude-sonnet-5-5", "databricks-claude-opus-5-5", "databricks-claude-haiku-5-5",
        "databricks-claude-sonnet-5", "system.ai.claude-sonnet-5-5", "databricks-claude-fable-5-2",
        "DATABRICKS-CLAUDE-SONNET-5-5",
    ])
    def test_claude5_rejects_temperature(self, ep):
        assert lc.rejects_temperature(ep)

    @pytest.mark.parametrize("ep", [
        "databricks-claude-sonnet-4-6", "databricks-claude-sonnet-4-5", "databricks-claude-haiku-4-5",
        "databricks-gpt-oss-120b", "databricks-meta-llama-3-3-70b-instruct", "", None,
        "databricks-claude-sonnet-50-test",
    ])
    def test_older_and_other_models_keep_temperature(self, ep):
        assert not lc.rejects_temperature(ep)

    def test_forced_tools(self):
        assert not lc.supports_forced_tools("databricks-claude-sonnet-5-5")
        assert not lc.supports_forced_tools("databricks-claude-opus-5-5")
        assert lc.supports_forced_tools("databricks-claude-haiku-5-5")
        assert lc.supports_forced_tools("databricks-claude-sonnet-4-6")
        assert lc.supports_forced_tools(None)


class TestLearnedFromErrors:
    def test_temperature_error_learned_for_unknown_name(self):
        ep = "my-provisioned-endpoint"
        assert not lc.rejects_temperature(ep)
        err = Exception("BAD_REQUEST: Model us.anthropic.x does not support the temperature parameter.")
        assert lc.note_error(ep, err) is True
        assert lc.rejects_temperature(ep)
        assert lc.note_error(ep, err) is False  # already known

    def test_forced_tool_errors_learned(self):
        for msg in ('tool_choice: type "tool" and "any" are not supported for this model.',
                    "Structured output is not supported for this model because its translation "
                    "requires forced tool use, which newer Anthropic models reject."):
            lc._reset_for_tests()
            assert lc.note_error("ep", Exception(msg))
            assert not lc.supports_forced_tools("ep")

    def test_unrelated_errors_teach_nothing(self):
        assert lc.note_error("ep", Exception("429 Too Many Requests")) is False
        assert lc.supports_forced_tools("ep") and not lc.rejects_temperature("ep")


class TestCompletionKwargs:
    def test_drops_temperature_for_claude5_only(self):
        assert "temperature" not in lc.completion_kwargs("databricks-claude-sonnet-5-5", temperature=0.1, max_tokens=5)
        assert lc.completion_kwargs("databricks-claude-sonnet-4-6", temperature=0.1)["temperature"] == 0.1


class TestMessageText:
    def test_string_passthrough(self):
        assert lc.message_text("hi") == "hi"

    def test_reasoning_parts_dropped(self):
        content = [{"type": "reasoning", "summary": [{"text": "thinking"}]},
                   {"type": "text", "text": '{"a": 1}'}]
        assert lc.message_text(content) == '{"a": 1}'

    def test_untyped_and_none(self):
        assert lc.message_text([{"text": "x"}, "y"]) == "x\ny"
        assert lc.message_text(None) == ""


class _FakeChat:
    """Stand-in for ChatDatabricks with the two hooks the compat class overrides."""

    def __init__(self, endpoint, temperature=0.0, **kw):
        self.model = endpoint
        self.temperature = temperature
        self.sent = []
        self.fail_first = kw.get("fail_first")

    def _prepare_inputs(self, messages, stop=None, **kw):
        return {"messages": messages, "temperature": self.temperature, "n": 1}

    def _generate(self, messages, **kw):
        data = self._prepare_inputs(messages)
        self.sent.append(data)
        if self.fail_first and len(self.sent) == 1:
            raise Exception("BAD_REQUEST: does not support the temperature parameter")
        return "ok"


class TestCompatClass:
    def test_temperature_omitted_for_claude5(self):
        cls = lc._compat_class(_FakeChat)
        llm = cls(endpoint="databricks-claude-sonnet-5-5", temperature=0.1)
        assert llm._generate([]) == "ok"
        assert "temperature" not in llm.sent[0]

    def test_temperature_kept_for_older_models(self):
        llm = lc._compat_class(_FakeChat)(endpoint="databricks-claude-sonnet-4-6", temperature=0.1)
        llm._generate([])
        assert llm.sent[0]["temperature"] == 0.1

    def test_unknown_endpoint_learns_and_retries_once(self):
        llm = lc._compat_class(_FakeChat)(endpoint="custom-ep", temperature=0.1, fail_first=True)
        assert llm._generate([]) == "ok"
        assert "temperature" in llm.sent[0] and "temperature" not in llm.sent[1]
        assert len(llm.sent) == 2

    def test_other_errors_not_retried(self):
        class Boom(_FakeChat):
            def _generate(self, messages, **kw):
                self.sent.append(1)
                raise RuntimeError("500 server error")

        llm = lc._compat_class(Boom)(endpoint="databricks-claude-sonnet-4-6")
        with pytest.raises(RuntimeError):
            llm._generate([])
        assert len(llm.sent) == 1

    def test_class_cached_per_base(self):
        assert lc._compat_class(_FakeChat) is lc._compat_class(_FakeChat)

    def test_real_langchain_hook_exists(self):
        dl = pytest.importorskip("databricks_langchain")
        if not isinstance(dl.ChatDatabricks, type):
            pytest.skip("databricks_langchain is stubbed in this test process")
        assert hasattr(dl.ChatDatabricks, "_prepare_inputs")


class TestInvokeStructuredOnClaude5:
    def test_starts_in_json_mode_and_skips_reasoning(self):
        from pydantic import BaseModel
        from dbxmetagen import chat_client

        class M(BaseModel):
            name: str

        chat_client._LLM_CACHE.clear()
        with patch.object(chat_client, "ChatDatabricks") as Chat:
            llm = Chat.return_value
            llm.invoke.return_value = types.SimpleNamespace(
                content=[{"type": "reasoning", "summary": []}, {"type": "text", "text": '{"name": "j"}'}],
                response_metadata={"finish_reason": "stop"},
            )
            assert chat_client.invoke_structured("databricks-claude-sonnet-5-5", [], M).name == "j"
        llm.with_structured_output.assert_not_called()
        chat_client._LLM_CACHE.clear()



class TestFinalAnswerFlattening:
    def _result(self, content, tool_calls=None):
        msg = types.SimpleNamespace(content=content, tool_calls=tool_calls or [])
        return types.SimpleNamespace(generations=[types.SimpleNamespace(message=msg)]), msg

    def test_list_content_becomes_text(self):
        res, msg = self._result([{"type": "reasoning", "summary": []}, {"type": "text", "text": "hello"}])
        lc._flatten_final_answers(res)
        assert msg.content == "hello"

    def test_tool_call_turns_untouched(self):
        raw = [{"type": "reasoning"}, {"type": "text", "text": "calling"}]
        res, msg = self._result(raw, tool_calls=[{"name": "t"}])
        lc._flatten_final_answers(res)
        assert msg.content is raw

    def test_compat_generate_flattens(self):
        class R(_FakeChat):
            def _generate(self, messages, **kw):
                m = types.SimpleNamespace(content=[{"type": "text", "text": "x"}], tool_calls=[])
                return types.SimpleNamespace(generations=[types.SimpleNamespace(message=m)])

        out = lc._compat_class(R)(endpoint="databricks-claude-sonnet-5-5")._generate([])
        assert out.generations[0].message.content == "x"


class TestChatModelFactory:
    def test_mock_cls_called_directly(self):
        cls = MagicMock()
        lc.chat_model(endpoint="ep", cls=cls, temperature=0.1)
        cls.assert_called_once_with(endpoint="ep", temperature=0.1)

    def test_real_class_gets_compat_subclass(self):
        llm = lc.chat_model("databricks-claude-sonnet-5-5", cls=_FakeChat, temperature=0.1)
        assert type(llm).__name__ == "CompatChatDatabricks" and isinstance(llm, _FakeChat)


class TestOntologyAiQueryParsing:
    def test_structured_result(self):
        from dbxmetagen.ontology import _ai_query_entity

        cls = types.SimpleNamespace(result=types.SimpleNamespace(entity_type="Person", confidence=0.9))
        assert _ai_query_entity(cls, True) == ("Person", 0.9)

    @pytest.mark.parametrize("text,expected", [
        ('{"entity_type": "Person", "confidence": 0.8}', ("Person", 0.8)),
        ('```json\n{"entity_type": "Order", "confidence": "0.7"}\n```', ("Order", 0.7)),
        ('Here you go: {"result": {"entity_type": "Product", "confidence": 1}}', ("Product", 1.0)),
        ("no json here", (None, None)),
        ('{"entity_type": null}', (None, None)),
    ])
    def test_text_result(self, text, expected):
        from dbxmetagen.ontology import _ai_query_entity

        assert _ai_query_entity(types.SimpleNamespace(result=text), False) == expected

    def test_missing_result(self):
        from dbxmetagen.ontology import _ai_query_entity

        assert _ai_query_entity(None, False) == (None, None)
        assert _ai_query_entity(types.SimpleNamespace(result=None, errorMessage="x"), True) == (None, None)


class TestNoBareChatDatabricks:
    def test_every_construction_goes_through_chat_model(self):
        import pathlib
        import re

        root = pathlib.Path(__file__).resolve().parents[1]
        offenders = []
        for base in (root / "src" / "dbxmetagen", root / "apps" / "dbxmetagen-app" / "app"):
            for f in base.rglob("*.py"):
                if "tests" in f.parts or "node_modules" in f.parts or f.name == "llm_compat.py":
                    continue
                for n, line in enumerate(f.read_text(encoding="utf-8", errors="ignore").splitlines(), 1):
                    if re.search(r"(?<![\w.])ChatDatabricks\(", line):
                        offenders.append(f"{f.relative_to(root)}:{n}")
        assert not offenders, "construct LLM clients via dbxmetagen.llm_compat.chat_model: " + ", ".join(offenders)
