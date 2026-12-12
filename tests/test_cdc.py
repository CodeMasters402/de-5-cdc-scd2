import sqlite3, sys, os, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from src.cdc import init_source, init_warehouse, apply_changes, seed_and_mutate

class TestCDC(unittest.TestCase):
    def setUp(self):
        self.src = sqlite3.connect(":memory:"); self.wh = sqlite3.connect(":memory:")
        init_source(self.src); init_warehouse(self.wh); seed_and_mutate(self.src)
        self.applied = apply_changes(self.src, self.wh)

    def test_all_changes_captured(self):
        self.assertEqual(self.src.execute("SELECT COUNT(*) FROM change_log").fetchone()[0], 13)
        self.assertEqual(self.applied, 13)

    def test_scd2_versions(self):
        v = dict(self.wh.execute("SELECT customer_id,COUNT(*) FROM dim_customer GROUP BY 1"))
        self.assertEqual(v, {1: 3, 2: 2, 3: 1, 4: 2, 5: 2, 6: 1})

    def test_one_current_per_live_customer(self):
        cur = dict(self.wh.execute("SELECT customer_id,COUNT(*) FROM dim_customer WHERE is_current=1 GROUP BY 1"))
        self.assertEqual(cur, {1: 1, 2: 1, 3: 1, 5: 1, 6: 1})  # 4 deleted -> none

    def test_noop_update_no_new_version_and_idempotent(self):
        self.assertEqual(apply_changes(self.src, self.wh), 0)

    def test_history_preserved(self):
        cities = [r[0] for r in self.wh.execute(
            "SELECT city FROM dim_customer WHERE customer_id=1 ORDER BY surrogate_key")]
        self.assertEqual(cities, ["Lahore", "Islamabad", "Islamabad"])

if __name__ == "__main__":
    unittest.main()
