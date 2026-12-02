"""Build the smart continuation once, without changing the caller's turn boundaries."""
import sys
import tracemalloc

from models import OpenAIMessage
from prefill import DEFAULT_PREFILL_INSTRUCTION, apply_prefill_compat, build_cot_guard


def test_smart_merges_only_the_adjacent_scalar_user_with_exact_separators():
    lead = OpenAIMessage(role="system", content="history")
    authored = OpenAIMessage(role="assistant", content="\n  résumé🙂<draft>\t ")
    empty = OpenAIMessage(role="assistant", content="\u3000")
    for previous in (
        OpenAIMessage(role="user", content="question\n", name="caller"),
        OpenAIMessage(role="user", content=""),
        OpenAIMessage(role="user", content=[{"type": "text", "text": "question"}]),
        OpenAIMessage(role="assistant", content="older reply"),
        None,
    ):
        history = [lead, previous] if previous is not None else [lead]
        messages = [*history, authored, empty]
        original = [msg.model_dump() for msg in messages]
        for template, intro, guard in (
            (" \t ", DEFAULT_PREFILL_INSTRUCTION, False), ("  Continue. \n", "Continue.", True),
        ):
            output, echo, active = apply_prefill_compat(messages, instruction_template=template, cot_guard=guard)
            merge = previous is not None and previous.role == "user" and isinstance(previous.content, str)
            kept = history[:-1] if merge else history
            assert len(output) == len(kept) + 1
            assert all(output[i] is msg for i, msg in enumerate(kept))
            expected = (previous.content + "\n\n" if merge else "") + intro + "\n\n" + authored.content
            if guard:
                expected += build_cot_guard("draft")
            assert output[-1] == OpenAIMessage(role="user", content=expected)
            assert active and echo is authored.content
            assert [msg.model_dump() for msg in messages] == original


def test_smart_peak_allocation_is_the_one_widened_result_plus_small_overhead():
    # ASCII user/prefix must widen for the default intro or the optional Unicode guard.
    # Allocate caller-owned inputs before tracing, and keep the final message live.
    user = OpenAIMessage(role="user", content="a" * (512 * 1024))
    authored = OpenAIMessage(role="assistant", content="b" * (512 * 1024) + "<draft>")
    for history, template in (([user, authored], ""), ([authored], "Continue.")):
        tracemalloc.start()
        try:
            output, echo, active = apply_prefill_compat(history, instruction_template=template, cot_guard=True)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        assert active and echo is authored.content
        assert peak <= sys.getsizeof(output[-1].content) + 128 * 1024
