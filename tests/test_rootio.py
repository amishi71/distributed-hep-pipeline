import importlib.util
import unittest

import numpy as np

from tests import helpers as H
from dhp.io import get_io
from dhp.io.events import pack_hists


@unittest.skipUnless(importlib.util.find_spec("uproot"), "uproot not installed (scaffold untested)")
class TestRootIO(unittest.TestCase):
    def test_roundtrip(self):
        io = get_io("root")
        arrays = {"m": np.linspace(2, 100, 50), "run": np.arange(50), **pack_hists({"mass": (np.arange(8.0), np.linspace(2, 110, 9))}),
                  "w": np.arange(5.0)}
        p = H.tmpdir() / "x.root"
        io.write_arrays(p, arrays, {"a": 1})
        back, meta = io.read_arrays(p)
        self.assertEqual(meta, {"a": 1})
        for k, v in arrays.items():
            np.testing.assert_allclose(back[k], v)


class TestRootIOImportsLazily(unittest.TestCase):
    def test_unknown_format_rejected_and_npz_default_works(self):
        with self.assertRaises(ValueError):
            get_io("parquet")
        self.assertTrue(hasattr(get_io("npz"), "read_arrays"))

    @unittest.skipIf(importlib.util.find_spec("uproot"), "uproot present")
    def test_root_format_without_uproot_fails_with_a_clear_message(self):
        with self.assertRaises(ImportError) as cm:
            get_io("root").write_arrays("/tmp/none.root", {"a": np.zeros(3)})
        self.assertIn("uproot", str(cm.exception))


if __name__ == "__main__":
    unittest.main()
