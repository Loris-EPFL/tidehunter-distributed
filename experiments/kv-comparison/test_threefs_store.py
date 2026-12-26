import tomllib
import unittest
from unittest import mock

import threefs_cloud as cloud
import threefs_store as store


class Files(unittest.TestCase):
    def test_written_toml_reads_back(self):
        document = {"a": 'x "y"', "on": False, "list": ["p", "q"],
                    "server": {"port": 8000, "groups": [{"listener": {"listen_port": 1}},
                                                        {"listener": {"listen_port": 2}}]},
                    "empty": []}
        self.assertEqual(tomllib.loads(store.toml_text(document)), document)

    def test_a_setting_reaches_every_group(self):
        document = {"server": {"base": {"groups": [{}, {}]}}}
        store.set_path(document, "server.base.groups.io_worker.ibsocket", "max_sge", 14)
        self.assertEqual([group["io_worker"]["ibsocket"]["max_sge"]
                          for group in document["server"]["base"]["groups"]], [14, 14])

    def test_every_chain_has_one_copy_and_nodes_share_them_equally(self):
        chains, table, targets = store.chain_files(store.TEST, [10001, 10002, 10003])
        rows = [line.split(",") for line in chains.splitlines()[1:]]
        self.assertEqual(len({chain for chain, _ in rows}), len(rows))
        self.assertEqual(len({target for _, target in rows}), len(rows))
        self.assertEqual(table.splitlines()[1:], [chain for chain, _ in rows])
        per_node = [sum(node == wanted for _, node, _ in targets) for wanted in (10001, 10002, 10003)]
        self.assertEqual(per_node, [store.TEST["targets_per_node"]] * 3)


class End(unittest.TestCase):
    def test_a_failed_trial_is_not_a_normal_end(self):
        listing = "gs://bucket/runs/r/box/marks/app-end-1"
        for status, reason in (("0\n", cloud.ENDED), ("1\n", "the trial failed with status 1")):
            with mock.patch.object(cloud, "current_attempt", return_value=1), \
                    mock.patch.object(cloud, "storage", return_value=(True, status)):
                self.assertEqual(cloud.ended("r", ["app"], listing), reason)


if __name__ == "__main__":
    unittest.main()
