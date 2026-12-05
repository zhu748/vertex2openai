"""Admission leases share code, not request-scoped state or proxy ownership."""
import gc
import unittest
import weakref
from unittest.mock import Mock, patch

import admission
from request_tracking import RequestTrace, current_trace


def reserve_for(limiter, trace):
    token = current_trace.set(trace)
    try:
        return limiter.reserve()
    finally:
        current_trace.reset(token)


class GenerationLeaseTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(admission.app_state, "get_committed_setting", return_value=1))

    def test_released_request_is_not_held_by_its_lease_type(self):
        def finish_request():
            limiter = admission.GenerationLimiter()
            trace = RequestTrace("/fixture")
            lease = reserve_for(limiter, trace)
            lease.release()
            return weakref.ref(trace), weakref.ref(limiter)

        # Observe lifetime before cyclic GC; do not depend on its scheduling.
        enabled = gc.isenabled()
        gc.disable()
        try:
            trace, limiter = finish_request()
            self.assertIsNone(trace())
            self.assertIsNone(limiter())
        finally:
            if enabled:
                gc.enable()

    def test_requests_share_type_but_not_lease_or_usage(self):
        general = admission.GenerationLimiter()
        image = admission.GenerationLimiter(traced=False)
        trace = RequestTrace("/fixture")
        first, second = reserve_for(general, trace), reserve_for(image, trace)
        self.assertIs(type(first), type(second))
        self.assertIs(first.trace, trace)
        self.assertIsNone(second.trace)
        self.assertIsNot(first.usage, second.usage)

        manager = Mock()
        first.usage.include(manager, "fixture")
        first.release("error", "write failed")
        first.release("succeeded")
        self.assertEqual((general.active, image.active), (0, 1))
        manager.release.assert_called_once_with("fixture")
        self.assertTrue(first.usage.closed)
        self.assertFalse(second.usage.closed)
        self.assertEqual((trace.data["outcome"], trace.data["last_error"]), ("error", "write failed"))
        second.release()
        self.assertEqual(image.active, 0)

    def test_trace_failures_do_not_strand_or_double_release_capacity(self):
        limiter = admission.GenerationLimiter()
        trace = Mock()
        trace.start_generation.side_effect = RuntimeError("start")
        with self.assertRaisesRegex(RuntimeError, "start"):
            reserve_for(limiter, trace)
        self.assertEqual(limiter.active, 0)
        trace.start_generation.side_effect = None
        trace.end_generation.side_effect = RuntimeError("end")
        lease = reserve_for(limiter, trace)
        with self.assertRaisesRegex(RuntimeError, "end"):
            lease.release("error", "first")
        lease.release("succeeded", "ignored")
        self.assertTrue(lease.usage.closed)
        self.assertEqual(limiter.active, 0)
        trace.end_generation.assert_called_once_with("error", "first")
