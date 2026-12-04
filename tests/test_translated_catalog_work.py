"""Discovery expands only enabled per-model aliases, without copying unrelated policy."""

import copy
import unittest
from unittest.mock import patch

import claude_protocol
from catalog_availability import CatalogAvailability
from translated_catalog import translated_variants


class CatalogWorkTests(unittest.TestCase):
    def test_no_per_root_copy_of_unrelated_settings(self):
        av = CatalogAvailability(True, frozenset(), True, frozenset(), False)
        neon = "gemini-4-neon"
        carbon = "gemini-4-carbon"
        stream_alias = neon + "-antitruncation-stream"
        unrelated = ["http://proxy.example:10000"]
        settings = {"anti_truncation_mode": "both", "proxy_urls": unrelated,
                    "model_overrides": {neon: {"anti_truncation_mode": "stream"}}}
        with patch("model_settings.copy.deepcopy", wraps=copy.deepcopy) as copying:
            variants = list(translated_variants([neon, stream_alias, carbon], av, settings))
        self.assertEqual(variants, [(neon, neon), (neon, neon + "-search"), (neon, stream_alias),
                                    (stream_alias, stream_alias), (carbon, carbon), (carbon, carbon + "-search")])
        self.assertFalse(any(call.args[0] is unrelated for call in copying.call_args_list))

    def test_alias_classification_is_lazy_and_scoped_to_the_ordered_catalog(self):
        aliases = claude_protocol.CANONICAL_CLAUDE_MODELS
        fixed = claude_protocol._CLAUDE_FAMILY_FALLBACK
        scope = "projects/image/locations/global/publishers/google/models/"
        a, b = (scope + "gemini-4.1-flash-pro-" + suffix for suffix in ("a", "b"))
        for rows, classify, chosen in (
            ([], False, (fixed["opus"], fixed["sonnet"], fixed["haiku"])),
            ([a, *fixed.values()], False, (fixed["opus"], fixed["sonnet"], fixed["haiku"])),
            ([a, b, fixed["opus"]], True, (fixed["opus"], a, a)),
            ([b, a, fixed["sonnet"]], True, (b, fixed["sonnet"], b)),
            ([a, b], True, (a, a, a)),
            ([b, a], True, (b, b, b)),
            (["gemini-9-pro-image"], True, (fixed["opus"], fixed["sonnet"], fixed["haiku"])),
        ):
            with (self.subTest(rows=rows),
                  patch.object(claude_protocol, "model_id_for_policy",
                               wraps=claude_protocol.model_id_for_policy) as lookup):
                targets = claude_protocol.canonical_claude_targets(rows)
                opus, sonnet, haiku = chosen
                expected = (opus, sonnet, haiku, sonnet, sonnet, haiku)
                self.assertEqual(list(targets.items()), list(zip(aliases, expected, strict=True)))
                self.assertEqual([call.args[0] for call in lookup.call_args_list], rows if classify else [])
