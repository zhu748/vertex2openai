"""Discovery expands only enabled per-model aliases, without copying unrelated policy."""

import copy
import unittest
from unittest.mock import patch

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
