"""Unit tests for adapt_observer and adapt_hooks."""

from __future__ import annotations

import unittest

from hflow import adapt_hooks, adapt_observer


class AdaptObserverStubTests(unittest.TestCase):
    def test_observer_and_fingerprint_stub(self) -> None:
        obs = adapt_observer.InFlightObserver(maxsize=4)
        self.assertEqual(obs.stats()["maxsize"], 4)
        fp1 = adapt_hooks.compute_semantic_fingerprint([{"model_id": "m-a"}, {"model_id": "m-b"}])
        fp2 = adapt_hooks.compute_semantic_fingerprint([{"model_id": "m-b"}, {"model_id": "m-a"}])
        self.assertEqual(fp1, fp2)


if __name__ == "__main__":
    unittest.main()
