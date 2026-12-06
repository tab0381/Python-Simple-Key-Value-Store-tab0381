import tempfile
import unittest
from pathlib import Path

from main import Store, execute


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "data.db"
        self.store = Store(self.path)

    def tearDown(self):
        self.temp.cleanup()

    def run_command(self, command):
        return execute(self.store, command.split())

    def test_set_overwrite_and_restart(self):
        self.run_command("SET color blue")
        self.run_command("SET color green")
        self.assertEqual(self.run_command("GET color"), ["green"])
        self.assertEqual(len(self.path.read_text().splitlines()), 2)
        self.assertEqual(execute(Store(self.path), ["GET", "color"]), ["green"])

    def test_transaction_abort_and_commit(self):
        self.run_command("BEGIN")
        self.run_command("SET temporary value")
        self.assertEqual(self.run_command("GET temporary"), ["value"])
        self.run_command("ABORT")
        self.assertEqual(self.run_command("GET temporary"), [""])
        self.run_command("BEGIN")
        self.run_command("SET saved value")
        self.run_command("COMMIT")
        self.assertEqual(execute(Store(self.path), ["GET", "saved"]), ["value"])

    def test_hash_list_counter_and_flush(self):
        self.run_command("HSET profile name Ada")
        self.assertEqual(self.run_command("HGET profile name"), ["Ada"])
        self.run_command("LPUSH queue first")
        self.run_command("RPUSH queue second")
        self.assertEqual(self.run_command("LRANGE queue 0 -1"), ["first", "second"])
        self.assertEqual(self.run_command("INCR visits"), ["1"])
        self.assertEqual(self.run_command("DECR visits"), ["0"])
        self.run_command("FLUSHDB")
        self.assertEqual(self.run_command("GET visits"), [""])


if __name__ == "__main__":
    unittest.main()
