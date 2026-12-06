"""An echoed Responses item ID identifies a delivered output, not a tool call."""

import asyncio
import base64
from contextlib import ExitStack
from copy import deepcopy
import json
from types import SimpleNamespace
from unittest.mock import patch

from starlette.requests import ClientDisconnect

import config
import signature_origin
import signature_store
from test_claude_omitted_signature_projection import new_cache
from asgi_peer import Peer
from test_responses_api import PATH, assistant, calls_in_wire, continuation, event_list, request, signature, thin_item
from test_schema_contract_fidelity import SchemaRouteHarness


CALL_IDS = ("same-call", "call_delimited__thought__YQ==")
FIRST = (b"\xfb\xff-old-1", b"\x05-old-2")
SECOND = (b"\x00new-1", b"\x8cnew-2")


def no_item_id(item):
    return {k: v for k, v in item.items() if k != "id"}


class ResponsesItemWitnessTests(SchemaRouteHarness):
    async def generate(self, history, stream, reply):
        self.reply = reply
        self.sent.clear()
        response = await self.client.post(PATH, json=request(input=history, stream=stream))
        self.assertEqual(response.status_code, 200, response.text[:220])
        if stream:
            terminal = event_list(response.text)[-1]
            self.assertEqual(terminal["type"], "response.completed")
            return terminal["response"]["output"]
        return response.json()["output"]

    async def issue(self, prompt, stream, signatures):
        return await self.generate(prompt, stream, [assistant(call_id, sig, shade=shade) for call_id, sig, shade in
                                   zip(CALL_IDS, signatures, ("blue", "red"), strict=True)])

    async def assert_replay(self, prompt, public, expected):
        self.reply = {"text": "Fixed fixture."}
        self.sent.clear()
        result = await self.client.post(PATH, json=request(input=continuation(prompt, public, reverse=True)))
        self.assertEqual(result.status_code, 200, result.text[:220])
        wire, = self.sent
        ids = [item["call_id"] for item in public]
        calls = calls_in_wire(wire, "functionCall")
        outputs = calls_in_wire(wire, "functionResponse")
        self.assertEqual([p["functionCall"]["id"] for p in calls], ids)
        self.assertEqual([p["functionResponse"]["id"] for p in outputs], ids)
        self.assertEqual([signature(p) for p in calls], list(expected))

    async def test_exact_item_vectors_distinguish_emissions_but_never_replace_call_ids(self):
        for self.channel in ("api_key", "web_proxy"):
            for stream in (False, True):
                with self.subTest(channel=self.channel, stream=stream):
                    prompt = f"Verify witnessed output for {self.channel}:{stream}."
                    first = [thin_item(i) for i in await self.issue(prompt, stream, FIRST)]
                    await self.assert_replay(prompt, [no_item_id(i) for i in first], FIRST)
                    later_full = await self.issue(prompt, stream, SECOND)
                    later = [thin_item(i) for i in later_full]
                    self.assertEqual([no_item_id(i) for i in first], [no_item_id(i) for i in later])
                    self.assertTrue(set(i["id"] for i in first).isdisjoint(i["id"] for i in later))

                    await self.assert_replay(prompt, first, FIRST)
                    await self.assert_replay(prompt, later, SECOND)
                    await self.assert_replay(prompt, [no_item_id(i) for i in later], (None, None))
                    await self.assert_replay(prompt, [first[0], later[1]], (None, None))

                    # An edited standard item ID still cannot override a genuine extension.
                    thick = [{**later_full[0], "id": "some-client-item"}, later_full[1]]
                    await self.assert_replay(prompt, thick, SECOND)

    async def test_descendant_receipt_requires_the_delivered_predecessor_chain(self):
        for provider, fallback in (("api_key", False), ("web_proxy", False), ("api_key", True)):
            for stream in (False, True):
                with self.subTest(provider=provider, fallback=fallback, stream=stream):
                    prompt = f"Distinct lineages for {provider}:{fallback}:{stream}."
                    later_id = "same-later-call"
                    third, fourth = b"descendant of first", b"descendant of second"

                    def configure(producer, *, via_standby=False):
                        self.channel = "web_proxy" if via_standby else producer
                        self.settings["cross_channel_fallback"] = via_standby
                        self.status_by_provider = {"web_proxy": 503} if via_standby else {}

                    def check_wire(ids, expected, *, via_standby=fallback):
                        if via_standby:
                            self.assertEqual(len(self.sent), 2)
                            self.assertIn("variables", self.sent[0])
                            self.assertNotIn("variables", self.sent[1])
                        else:
                            self.assertEqual(len(self.sent), 1)
                        calls = calls_in_wire(self.sent[-1], "functionCall")
                        outputs = calls_in_wire(self.sent[-1], "functionResponse")
                        self.assertEqual([part["functionCall"]["id"] for part in calls], ids)
                        self.assertEqual([part["functionResponse"]["id"] for part in outputs], ids)
                        self.assertEqual([signature(part) for part in calls], list(expected))

                    async def branch(first_signatures, later_signature):
                        configure(provider)
                        first = [thin_item(item) for item in await self.issue(prompt, stream, first_signatures)]
                        configure(provider, via_standby=fallback)
                        history = continuation(prompt, first, reverse=True)
                        later, = await self.generate(history, stream, assistant(later_id, later_signature))
                        check_wire(list(CALL_IDS), first_signatures)
                        return first, later

                    async def follow(first, later, expected, *, other_channel=False):
                        via_standby = fallback and not other_channel
                        configure("web_proxy" if other_channel else provider, via_standby=via_standby)
                        history = [*continuation(prompt, first), later,
                                   {"type": "function_call_output", "call_id": later_id, "output": "ok"}]
                        await self.generate(history, stream, {"text": "Final fixture."})
                        check_wire([*CALL_IDS, later_id], expected, via_standby=via_standby)

                    first, later_full = await branch(FIRST, third)
                    later = thin_item(later_full)
                    await follow(first, later, (*FIRST, third))
                    await follow([no_item_id(item) for item in first], no_item_id(later), (*FIRST, third))
                    # Removing only the current IDs is not an entirely ID-less history.
                    with self.subTest(edit="drop only current IDs"):
                        await follow(first, no_item_id(later), (*FIRST, None))

                    second, newest_full = await branch(SECOND, fourth)
                    newest = thin_item(newest_full)
                    await follow(second, newest, (*SECOND, fourth))
                    await follow(first, later, (*FIRST, third))
                    with self.subTest(edit="splice branch A into branch B's continuation"):
                        await follow(first, newest, (*FIRST, None))
                    with self.subTest(edit="splice branch B into branch A's continuation"):
                        await follow(second, later, (*SECOND, None))
                    for edited in (
                        [no_item_id(item) for item in first],
                        [first[0], no_item_id(first[1])],
                        [first[0], {**first[1], "id": None}],
                        [first[0], {**first[1], "id": "fc_" + "0" * 32}],
                        [{**first[0], "id": first[1]["id"]}, {**first[1], "id": first[0]["id"]}],
                    ):
                        await follow(edited, later, (None, None, None))

                    # Receipt failure never overrides original bytes a client
                    # actually sends. The other channel still can't use cache.
                    await follow(second, later_full, (*SECOND, third))
                    if fallback:
                        await follow(first, later, (None, None, None), other_channel=True)

    async def test_unissued_prior_vector_cannot_anchor_a_new_exact_receipt(self):
        for self.channel in ("api_key", "web_proxy"):
            prompt = f"No prior gateway receipt ({self.channel})."
            prior = {"type": "function_call", "id": "fc_" + "0" * 32, "call_id": "external-call",
                     "name": "count_colors", "arguments": "{}"}
            history = continuation(prompt, [prior])
            later, = await self.generate(history, False, assistant("new-call", b"new developer fixture"))
            for current, expected in ((thin_item(later), None), (later, b"new developer fixture")):
                result = {"type": "function_call_output", "call_id": "new-call", "output": "done"}
                await self.generate([*history, current, result], False, {"text": "Final fixture."})
                calls = calls_in_wire(self.sent[-1], "functionCall")
                self.assertEqual([signature(part) for part in calls], [None, expected])

    async def assert_descendant(self, prompt, parents, child, expected, *, stream):
        result = {"type": "function_call_output", "call_id": child["call_id"], "output": "ok"}
        await self.generate([*continuation(prompt, parents, reverse=True), child, result],
                            stream, {"text": "Final fixture."})
        wire, = self.sent
        ids = [item["call_id"] for item in (*parents, child)]
        for field in ("functionCall", "functionResponse"):
            self.assertEqual([part[field]["id"] for part in calls_in_wire(wire, field)], ids)
        self.assertEqual([signature(part) for part in calls_in_wire(wire, "functionCall")], list(expected))

    async def test_receipt_cannot_join_explicit_bytes_from_a_different_parent(self):
        for self.channel in ("api_key", "web_proxy"):
            for stream in (False, True):
                with self.subTest(channel=self.channel, stream=stream), ExitStack() as stack:
                    new_cache(stack)
                    prompt = "Select original bytes from two delivered parents."
                    first = await self.issue(prompt, stream, FIRST)
                    second = await self.issue(prompt, stream, SECOND)
                    first_thin = [thin_item(item) for item in first]
                    original, = await self.generate(continuation(prompt, first_thin), stream,
                                                   assistant("child", b"child of first"))
                    mixed = [{**first_thin[0], "extra_content": second[0]["extra_content"]}, first_thin[1]]
                    await self.assert_descendant(prompt, mixed, thin_item(original), (SECOND[0], None, None),
                                                 stream=stream)
                    await self.assert_descendant(prompt, mixed, original, (SECOND[0], None, b"child of first"),
                                                 stream=stream)

                    # Base64 representation is not lineage; actual bytes are.
                    encoded = base64.urlsafe_b64encode(FIRST[0]).decode().rstrip("=")
                    same_bytes = [{**first_thin[0], "extra_content": {"google": {"thought_signature": encoded}}},
                                  first_thin[1]]
                    await self.assert_descendant(prompt, same_bytes, thin_item(original), (*FIRST, b"child of first"),
                                                 stream=stream)

                    # Creating a new child under the contradicted parent must
                    # not grant it a receipt anchored to the first parent.
                    altered, = await self.generate(continuation(prompt, mixed), stream,
                                                  assistant("child", b"child of changed parent"))
                    self.assertEqual([signature(p) for p in calls_in_wire(self.sent[-1], "functionCall")],
                                     [SECOND[0], None])
                    await self.assert_descendant(prompt, first_thin, thin_item(altered), (*FIRST, None), stream=stream)
                    await self.assert_descendant(prompt, first_thin, altered, (*FIRST, b"child of changed parent"),
                                                 stream=stream)
                    # The weak projection cannot distinguish these two child
                    # emissions, but the first child's exact receipt survives.
                    await self.assert_descendant(prompt, [no_item_id(item) for item in first_thin],
                                                 no_item_id(thin_item(altered)), (None, None, None), stream=stream)
                    await self.assert_descendant(prompt, first_thin, thin_item(original), (*FIRST, b"child of first"),
                                                 stream=stream)

    async def test_receipt_binds_signed_ordinary_positions_before_inferring_a_tool_or_child(self):
        first_ordinary = b"\xfb\xff-ordinary A"
        other_ordinary = b"\xfd\xfe-ordinary B"
        parent_sig, child_sig = b"original tool A", b"original child of A"
        for self.channel in ("api_key", "web_proxy"):
            for stream in (False, True):
                for kind in ("text", "thought"):
                    with self.subTest(channel=self.channel, stream=stream, kind=kind), ExitStack() as stack:
                        new_cache(stack)
                        prompt = "Check the ordinary Parts of a tool turn."

                        def parts(sig, signed_position=0):
                            return [{"text": text, **({"thought": True} if kind == "thought" else {}),
                                     **({"thoughtSignature": base64.b64encode(sig).decode()}
                                        if i == signed_position else {})}
                                    for i, text in enumerate(("Inspect ", "colors."))]

                        def model_parts():
                            wire = self.sent[-1].get("variables", self.sent[-1])
                            return [p for turn in wire["contents"] if turn["role"] == "model" for p in turn["parts"]]

                        async def replay(owner, call, leaf, expected, ordinary):
                            result = {"type": "function_call_output", "call_id": leaf["call_id"], "output": "ok"}
                            await self.generate([*continuation(prompt, [owner, call]), leaf, result], stream,
                                                {"text": "Finished."})
                            wire = self.sent[-1]
                            ids = [call["call_id"], leaf["call_id"]]
                            for field in ("functionCall", "functionResponse"):
                                self.assertEqual([p[field]["id"] for p in calls_in_wire(wire, field)], ids)
                            self.assertEqual([signature(p) for p in calls_in_wire(wire, "functionCall")], expected)
                            owners = [(p["text"], bool(p.get("thought")), signature(p))
                                      for p in model_parts() if "text" in p and signature(p)]
                            self.assertEqual(owners, [(text, kind == "thought", sig) for text, sig in ordinary])

                        a, call = await self.generate(prompt, stream, [*parts(first_ordinary), assistant("parent", parent_sig)])
                        b, other_call = await self.generate(prompt, stream, [
                            *parts(other_ordinary), assistant("parent", b"original tool B")])
                        moved, _ = await self.generate(prompt, stream, [
                            *parts(first_ordinary, signed_position=1), assistant("parent", b"other placement")])
                        self.assertNotEqual(call["id"], other_call["id"])
                        self.assertEqual(call["call_id"], other_call["call_id"])
                        thin_call = thin_item(call)
                        child, = await self.generate(continuation(prompt, [a, thin_call]), stream, assistant("child", child_sig))
                        self.assertEqual([signature(p) for p in model_parts()], [first_ordinary, None, parent_sig])
                        leaf = thin_item(child)
                        await replay(a, thin_call, leaf, [parent_sig, child_sig], [("Inspect ", first_ordinary)])

                        # Compare originals, not spelling or the unused top-level duplicate.
                        equivalent = deepcopy(a)
                        normalized = equivalent["extra_content"]["google"]
                        normalized["ordinary_parts"][0]["thought_signature"] = (
                            base64.urlsafe_b64encode(first_ordinary).decode().rstrip("="))
                        normalized["thought_signature"] = base64.b64encode(other_ordinary).decode()
                        await replay(equivalent, thin_call, leaf, [parent_sig, child_sig], [("Inspect ", first_ordinary)])

                        no_order = deepcopy(a)
                        del no_order["extra_content"]["google"]["part_order"]
                        malformed = deepcopy(a)
                        malformed["extra_content"]["google"]["ordinary_parts"][0]["thought_signature"] = "*invalid-original*"
                        wrong_text = deepcopy(a)
                        wrong_text["extra_content"]["google"]["ordinary_parts"][0]["text"] = "Unrelated"
                        for owner, originals in (
                            (b, [("Inspect ", other_ordinary)]),
                            (moved, [("colors.", first_ordinary)]),
                            (no_order, [("Inspect ", first_ordinary)]),
                            (malformed, []), (wrong_text, []), (thin_item(a), []),
                        ):
                            await replay(owner, thin_call, leaf, [None, None], originals)

                        # Exact-mismatch veto must not rewrite any explicit Part
                        # or call carrier, even when their ancestry differs.
                        await replay(b, call, child, [parent_sig, child_sig], [("Inspect ", other_ordinary)])
                        altered, = await self.generate(continuation(prompt, [b, thin_call]), stream,
                                                       assistant("altered child", b"original child of altered history"))
                        self.assertEqual([signature(p) for p in model_parts()], [other_ordinary, None, None])
                        await replay(a, thin_call, thin_item(altered), [parent_sig, None], [("Inspect ", first_ordinary)])
                        await replay(b, thin_call, thin_item(altered), [None, None], [("Inspect ", other_ordinary)])

                        # Omitting all item IDs must not borrow A's ordinary
                        # context through the legacy visible-only alias.
                        idless, idless_leaf = no_item_id(thin_call), no_item_id(leaf)
                        await replay(a, idless, idless_leaf, [None, None], [("Inspect ", first_ordinary)])
                        await replay(thin_item(a), idless, idless_leaf, [None, None], [])
                        await replay(a, thin_call, leaf, [parent_sig, child_sig], [("Inspect ", first_ordinary)])

    async def test_new_explicit_signature_on_unsigned_predecessor_slot_breaks_lineage(self):
        for self.channel in ("api_key", "web_proxy"):
            for stream in (False, True):
                with self.subTest(channel=self.channel, stream=stream), ExitStack() as stack:
                    new_cache(stack)
                    prompt = "Check an originally unsigned follower."
                    first = [thin_item(item) for item in await self.issue(prompt, stream, (FIRST[0], None))]
                    child, = await self.generate(continuation(prompt, first), stream, assistant("child", b"child"))
                    await self.assert_descendant(prompt, first, thin_item(child), (FIRST[0], None, b"child"),
                                                 stream=stream)
                    changed = [first[0], {**first[1], "extra_content": {
                        "google": {"thought_signature": base64.b64encode(SECOND[1]).decode()}}}]
                    await self.assert_descendant(prompt, changed, thin_item(child), (None, SECOND[1], None),
                                                 stream=stream)

    async def test_child_at_different_destination_cannot_reuse_prior_receipt_lineage(self):
        for source, destination in (("api_key", "web_proxy"), ("web_proxy", "api_key")):
            for stream in (False, True):
                for carry_parent in (False, True):
                    with self.subTest(source=source, destination=destination, stream=stream,
                                      carry_parent=carry_parent), ExitStack() as stack:
                        new_cache(stack)
                        prompt = "Do not infer bytes across a different Vertex resource."
                        self.channel = source
                        first = await self.issue(prompt, stream, FIRST)
                        first_thin = [thin_item(item) for item in first]
                        self.channel = destination
                        history = continuation(prompt, first if carry_parent else first_thin)
                        child, = await self.generate(history, stream, assistant("child", b"other route"))
                        self.assertEqual([signature(part) for part in calls_in_wire(self.sent[-1], "functionCall")],
                                         list(FIRST if carry_parent else (None, None)))
                        await self.assert_descendant(prompt, first, thin_item(child), (*FIRST, None), stream=stream)
                        await self.assert_descendant(prompt, first, child, (*FIRST, b"other route"), stream=stream)

    async def test_all_idless_legacy_history_keeps_legacy_child_recovery(self):
        for self.channel in ("api_key", "web_proxy"):
            for stream in (False, True):
                with self.subTest(channel=self.channel, stream=stream), ExitStack() as stack:
                    new_cache(stack)
                    prompt = "Older clients may omit every output item ID."
                    first = [no_item_id(thin_item(item)) for item in await self.issue(prompt, stream, FIRST)]
                    child, = await self.generate(continuation(prompt, first), stream, assistant("child", b"legacy"))
                    await self.assert_descendant(prompt, first, thin_item(child), (*FIRST, None), stream=stream)
                    await self.assert_descendant(prompt, first, no_item_id(thin_item(child)),
                                                 (*FIRST, b"legacy"), stream=stream)

    async def test_idless_known_contradiction_vetoes_inferred_sibling_descendant_and_publication(self):
        for self.channel in ("api_key", "web_proxy"):
            for stream in (False, True):
                with self.subTest(channel=self.channel, stream=stream), ExitStack() as stack:
                    new_cache(stack)
                    prompt = "Keep an ID-less tool history when all known originals agree."
                    other = await self.issue(prompt + " Independent.", stream, SECOND)
                    parents = [no_item_id(thin_item(item)) for item in await self.issue(prompt, stream, FIRST)]
                    child_signature = b"child generated with the first parent"
                    child, = await self.generate(continuation(prompt, parents), stream,
                                                 assistant("legacy-child", child_signature))
                    leaf = no_item_id(thin_item(child))
                    await self.assert_descendant(prompt, parents, leaf, (*FIRST, child_signature), stream=stream)

                    # Compare originals, not whether the client normalized Base64.
                    unpadded = base64.urlsafe_b64encode(FIRST[0]).decode().rstrip("=")
                    equivalent = [{**parents[0], "extra_content": {"google": {"thought_signature": unpadded}}},
                                  parents[1]]
                    await self.assert_descendant(prompt, equivalent, leaf, (*FIRST, child_signature), stream=stream)

                    # The unique scoped record is for a different genuine
                    # original. The echo wins on its own slot, not on others.
                    changed = [{**parents[0], "extra_content": other[0]["extra_content"]}, parents[1]]
                    await self.assert_descendant(prompt, changed, leaf, (SECOND[0], None, None), stream=stream)
                    await self.assert_descendant(prompt, changed, no_item_id(child),
                                                 (SECOND[0], None, child_signature), stream=stream)

                    new_signature = b"child generated under the contradiction"
                    altered, = await self.generate(continuation(prompt, changed), stream,
                                                   assistant("altered-child", new_signature))
                    self.assertEqual([signature(p) for p in calls_in_wire(self.sent[-1], "functionCall")],
                                     [SECOND[0], None])
                    self.assertEqual(base64.b64decode(altered["extra_content"]["google"]["thought_signature"]),
                                     new_signature)
                    for history, expected in ((parents, FIRST), (changed, (SECOND[0], None))):
                        await self.assert_descendant(prompt, history, no_item_id(thin_item(altered)),
                                                     (*expected, None), stream=stream)
                        await self.assert_descendant(prompt, history, no_item_id(altered),
                                                     (*expected, new_signature), stream=stream)

                    # Nothing in those lookups invalidated the clean child.
                    await self.assert_descendant(prompt, parents, leaf, (*FIRST, child_signature), stream=stream)
                    # A delivered generation under contradictory ancestry must
                    # fence a colliding weak alias even if its final bytes agree.
                    # An attempted but unconfirmed final ASGI send cannot do so.
                    self.reply = assistant("legacy-child", child_signature)
                    lost = Peer(PATH, payload=request(input=continuation(prompt, changed), stream=stream))

                    async def drop_final(message):
                        if message["type"] == "http.response.body" and not message.get("more_body"):
                            await lost.drop()

                    await asyncio.wait_for(lost.run(drop_final), 2)
                    await self.assert_descendant(prompt, parents, leaf, (*FIRST, child_signature), stream=stream)
                    await self.generate(continuation(prompt, changed), stream,
                                        assistant("legacy-child", child_signature))
                    await self.assert_descendant(prompt, parents, leaf, (*FIRST, None), stream=stream)

    async def test_idless_new_original_on_a_proven_unsigned_follower_vetoes_inference(self):
        for self.channel in ("api_key", "web_proxy"):
            for stream in (False, True):
                with self.subTest(channel=self.channel, stream=stream), ExitStack() as stack:
                    new_cache(stack)
                    prompt = "Distinguish an observed unsigned follower from a miss."
                    parents = [no_item_id(thin_item(item)) for item in
                               await self.issue(prompt, stream, (FIRST[0], None))]
                    child, = await self.generate(continuation(prompt, parents), stream,
                                                 assistant("child", b"unsigned ancestor"))
                    leaf = no_item_id(thin_item(child))
                    await self.assert_descendant(prompt, parents, leaf, (FIRST[0], None, b"unsigned ancestor"),
                                                 stream=stream)
                    changed = [parents[0], {**parents[1], "extra_content": {
                        "google": {"thought_signature": base64.b64encode(SECOND[1]).decode()}}}]
                    await self.assert_descendant(prompt, changed, leaf, (None, SECOND[1], None), stream=stream)

    async def test_idless_nondiagnostic_records_do_not_assert_a_contradiction(self):
        for self.channel in ("api_key", "web_proxy"):
            for stream in (False, True):
                for unavailable in ("different prefix", "unsigned first", "ambiguous"):
                    with self.subTest(channel=self.channel, stream=stream, unavailable=unavailable), ExitStack() as stack:
                        new_cache(stack)
                        prompt = "An explicit carrier with no unique diagnostic record."
                        issued = await self.issue(prompt, stream, (
                            None if unavailable == "unsigned first" else FIRST[0], FIRST[1]))
                        if unavailable == "different prefix":
                            prompt += " This is another conversation."
                        elif unavailable == "ambiguous":
                            await self.issue(prompt, stream, (b"another issued original", FIRST[1]))
                        parents = [no_item_id(thin_item(item)) for item in issued]
                        parents[0]["extra_content"] = {"google": {
                            "thought_signature": base64.b64encode(SECOND[0]).decode()}}
                        child, = await self.generate(continuation(prompt, parents), stream,
                                                     assistant("child", b"legacy best effort"))
                        sibling = None if unavailable == "different prefix" else FIRST[1]
                        await self.assert_descendant(prompt, parents, no_item_id(thin_item(child)),
                                                     (SECOND[0], sibling, b"legacy best effort"), stream=stream)

    async def test_idless_explicit_originals_can_exceed_only_the_private_comparison_budget(self):
        for self.channel in ("api_key", "web_proxy"):
            with self.subTest(channel=self.channel), ExitStack() as stack:
                new_cache(stack)
                prompt = "Bound historical carrier comparisons, not protocol delivery."
                original = b"\xff" * 1024
                first = await self.issue(prompt, False, (original, FIRST[1]))
                parents = [no_item_id(thin_item(item)) for item in first]
                child, = await self.generate(continuation(prompt, parents), False, assistant("child", b"original child"))
                leaf = no_item_id(thin_item(child))
                carried = [no_item_id(first[0]), parents[1]]
                await self.assert_descendant(prompt, carried, leaf, (original, FIRST[1], b"original child"), stream=False)
                with patch.object(signature_origin, "_MAX_TEXT", 1024):
                    await self.assert_descendant(prompt, carried, leaf, (original, None, None), stream=False)
                # Exhausting proof work for a lookup does not change the cache.
                await self.assert_descendant(prompt, parents, leaf, (original, FIRST[1], b"original child"), stream=False)

    async def test_different_adapters_to_same_qualified_destination_keep_lineage(self):
        self.settings["express_location"] = "global"
        self.key_manager.get_express_record = lambda **_: {"key": "fixture-key", "project_id": "fixture"}
        for source, destination in (("api_key", "web_proxy"), ("web_proxy", "api_key")):
            for stream in (False, True):
                with self.subTest(source=source, destination=destination, stream=stream), ExitStack() as stack:
                    new_cache(stack)
                    prompt = "Both adapters target the same qualified Vertex model."
                    self.channel = source
                    first = [thin_item(item) for item in await self.issue(prompt, stream, FIRST)]
                    self.channel = destination
                    child, = await self.generate(continuation(prompt, first), stream,
                                                 assistant("child", b"same route"))
                    self.assertEqual([signature(part) for part in calls_in_wire(self.sent[-1], "functionCall")],
                                     list(FIRST))
                    await self.assert_descendant(prompt, first, thin_item(child), (*FIRST, b"same route"),
                                                 stream=stream)

    async def test_expired_predecessor_does_not_anchor_a_still_live_descendant(self):
        self.channel = "api_key"
        with ExitStack() as stack:
            new_cache(stack)
            clock = SimpleNamespace(now=0)
            stack.enter_context(patch.object(signature_store, "time", SimpleNamespace(monotonic=lambda: clock.now)))
            prompt = "Bound the life of receipts nested under an older batch."
            predecessor = [thin_item(item) for item in await self.issue(prompt, False, FIRST)]
            history = continuation(prompt, predecessor)
            clock.now = 10
            body = assistant("child", b"later provider fixture")
            later, = await self.generate(history, False, body)
            result = {"type": "function_call_output", "call_id": "child", "output": "ok"}
            for now, expected in ((11, (*FIRST, b"later provider fixture")),
                                  (signature_store.DEFAULT_TTL_SECONDS + 5, (None, None, None))):
                clock.now = now
                await self.generate([*history, thin_item(later), result], False, {"text": "Okay."})
                calls = calls_in_wire(self.sent[-1], "functionCall")
                self.assertEqual([signature(part) for part in calls], list(expected))

    async def test_incomplete_unknown_or_changed_vector_cannot_use_positive_legacy_origin(self):
        for self.channel in ("api_key", "web_proxy"):
            for stream in (False, True):
                with self.subTest(channel=self.channel, stream=stream):
                    prompt = f"Preserve actual output for {self.channel}:{stream}."
                    first, second = [thin_item(i) for i in await self.issue(prompt, stream, FIRST)]
                    await self.assert_replay(prompt, [no_item_id(first), no_item_id(second)], FIRST)
                    for label, history in (
                        ("absent half", [first, no_item_id(second)]),
                        ("null half", [first, {**second, "id": None}]),
                        ("malformed hint", [{**first, "id": "some-client-item"}, second]),
                        ("unknown issued shape", [first, {**second, "id": "fc_" + "0" * 32}]),
                        ("duplicate", [first, {**second, "id": first["id"]}]),
                        ("swapped binding", [{**first, "id": second["id"]}, {**second, "id": first["id"]}]),
                        ("different call order", [second, first]),
                        ("different arguments", [{**first, "arguments": '{"shade":"cyan"}'}, second]),
                    ):
                        with self.subTest(edit=label):
                            await self.assert_replay(prompt, history, (None, None))
                    await self.assert_replay(prompt + " Edited.", [first, second], (None, None))

    async def test_expiration_withholds_and_keeps_the_whole_live_batch_including_an_unsigned_slot(self):
        for self.channel in ("api_key", "web_proxy"):
            with self.subTest(channel=self.channel), ExitStack() as stack:
                new_cache(stack)
                clock = SimpleNamespace(now=0)
                stack.enter_context(patch.object(signature_store, "time", SimpleNamespace(monotonic=lambda: clock.now)))
                prompt = f"Expired witness for {self.channel}."
                old = [thin_item(i) for i in await self.issue(prompt, False, FIRST)]
                clock.now = signature_store.DEFAULT_TTL_SECONDS + 1
                later = [thin_item(i) for i in await self.issue(prompt, False, (SECOND[0], None))]
                await self.assert_replay(prompt, old, (None, None))
                await self.assert_replay(prompt, later, (SECOND[0], None))
                # This is not a legacy miss: the visible batch has a fresh,
                # positive unanchored record whose bytes must not be borrowed.
                await self.assert_replay(prompt, [no_item_id(i) for i in later], (SECOND[0], None))
                with patch.object(config, "GEMINI_STRICT_THOUGHT_SIGNATURES", True):
                    await self.assert_replay(prompt, later, (SECOND[0], None))
                    self.sent.clear()
                    response = await self.client.post(PATH, json=request(input=continuation(prompt, old)))
                    self.assertEqual(response.status_code, 400, response.text[:200])
                    self.assertIn("signature", response.text)
                    self.assertEqual(self.sent, [])

    async def test_only_after_public_delivery_can_an_item_witness_authorize_replay(self):
        for self.channel in ("api_key", "web_proxy"):
            for stream in (False, True):
                for spec, failure in (("2.4", "raise"), ("2.4", "silent"), ("2.3", "silent")):
                    with self.subTest(channel=self.channel, stream=stream, spec=spec, failure=failure):
                        prompt = f"Sent receipt control {self.channel}:{stream}:{spec}:{failure}."
                        first = [thin_item(i) for i in await self.issue(prompt, stream, FIRST)]
                        self.reply = [assistant(call_id, sig, shade=shade) for call_id, sig, shade in
                                      zip(CALL_IDS, SECOND, ("blue", "red"), strict=True)]
                        peer = Peer(PATH, payload=request(input=prompt, stream=stream), spec=spec)
                        attempted = []

                        async def stop_at_final_body(message):
                            if message["type"] != "http.response.body" or message.get("more_body"):
                                return
                            attempted.append(message["body"])
                            if failure == "raise":
                                raise OSError("test peer not accepting final write")
                            await peer.drop()

                        if failure == "raise":
                            with self.assertRaises((OSError, ClientDisconnect)):
                                await asyncio.wait_for(peer.run(stop_at_final_body), 2)
                        else:
                            await asyncio.wait_for(peer.run(stop_at_final_body), 2)
                        body, = attempted
                        if stream:
                            raw = peer.delivered_body
                            terminal = event_list(raw.decode())[-1]
                            self.assertEqual(terminal["type"], "response.completed")
                            abandoned = terminal["response"]["output"]
                        else:
                            abandoned = json.loads(body)["output"]
                        await self.assert_replay(prompt, [thin_item(i) for i in abandoned], (None, None))
                        await self.assert_replay(prompt, first, FIRST)
                        await self.assert_replay(prompt, [no_item_id(i) for i in first], FIRST)


def test_parallel_receipt_packs_the_original_slots_without_an_extra_batch_copy(monkeypatch):
    import tracemalloc

    originals = (b"\x00A" * 96_000, None, b"\xffB" * 96_000)
    keys = (b"first", b"unsigned", b"third")
    destination = b"fixture-destination"
    records = []

    def register(observed, signatures, target):
        assert observed is keys and signatures is originals and target is destination

    sink = SimpleNamespace(register_origin_batch=register, put_record=lambda key, record: records.append(record))
    monkeypatch.setattr(signature_origin, "signature_store", sink)
    tracing = tracemalloc.is_tracing()
    if not tracing:
        tracemalloc.start()
    try:
        reference = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        signature_origin.publish_responses_item_origins(
            keys, originals, destination, b"witness", lineage=signature_origin.ResponsesLineage(), ordinary=b"")
        peak = tracemalloc.get_traced_memory()[1] - reference
    finally:
        if not tracing:
            tracemalloc.stop()
    receipt, = records
    assert receipt.state is signature_store.SignatureState.SIGNED and receipt.destination is destination
    expected = b"".join(len(raw or b"").to_bytes(4, "big") + (raw or b"") for raw in originals)
    assert receipt.signature == expected
    assert peak < len(expected) * 3 // 2


def test_receipt_preserves_nonbuiltin_payload_concatenation(monkeypatch):
    class Tagged(bytes):
        def __radd__(self, header):
            calls.append(header)
            return header + b"q"

    calls, records = [], []
    sink = SimpleNamespace(register_origin_batch=lambda *args: None,
                           put_record=lambda key, record: records.append(record))
    monkeypatch.setattr(signature_origin, "signature_store", sink)
    plain = b"x" * 24_000
    signature_origin.publish_responses_item_origins(
        (b"a", b"b"), (plain, Tagged(b"p")), b"local", b"witness",
        lineage=signature_origin.ResponsesLineage(), ordinary=b"")
    assert calls == [b"\x00\x00\x00\x01"]
    assert records[0].signature == len(plain).to_bytes(4, "big") + plain + calls[0] + b"q"
