import socket
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import aerospike_store as store

ADDRESSES = ["10.0.0.1", "10.0.0.2", "10.0.0.3"]


def observed(settings):
    return {**settings, "build": store.SERVER_VERSION, "edition": "Aerospike Community Edition"}


class Settings(unittest.TestCase):
    def test_every_setting_reaches_the_config_file_of_its_server(self):
        settings = {**store.SETTINGS, **store.TEST_SETTINGS}
        lines = [line.strip() for line in
                 store.config_text(settings, ADDRESSES[1], ADDRESSES, 2).splitlines()]
        for key, value in settings.items():
            if key in (store.FILES, "namespace.storage-engine"):
                continue
            if key.endswith("commit-to-device"):
                # The Community Edition refuses it in the file.
                self.assertFalse(any(line.startswith("commit-to-device") for line in lines))
                continue
            self.assertIn(f"{key.rsplit('.', 1)[1]} {value}", lines)
        self.assertIn("node-id A2", lines)
        self.assertIn("storage-engine device {", lines)
        self.assertEqual([line for line in lines if line.startswith("file /")],
                         [f"file /data/kv-{index}.dat" for index in range(4)])
        self.assertEqual(sum(line.startswith("mesh-seed-address-port ") for line in lines), 3)

    def test_a_server_that_differs_from_the_plan_is_reported(self):
        self.assertEqual(store.differences(store.SETTINGS, observed(store.SETTINGS)), [])
        for key, wrong in (("namespace.storage-engine.read-page-cache", "false"),
                           ("service.service-threads", "8"), (store.FILES, "1"),
                           ("build", "8.1.2.6"), ("edition", "Aerospike Enterprise Edition")):
            found = store.differences(store.SETTINGS, {**observed(store.SETTINGS), key: wrong})
            self.assertEqual(len(found), 1, (key, found))


class Image(unittest.TestCase):
    def test_only_the_pinned_image_is_accepted_from_either_docker_store(self):
        def docker(identity):
            return lambda *args, **kwargs: identity if args[0] == "image" else ""

        with patch.object(store, "docker", docker("sha256:" + "0" * 64)):
            with self.assertRaises(RuntimeError):
                store.ensure_image(Path("/nonexistent"))
        for identity in store.IMAGE_IDS:
            with patch.object(store, "docker", docker(identity)):
                self.assertEqual(store.ensure_image(Path("/nonexistent")), identity)


class Info(unittest.TestCase):
    def serve(self, reply):
        listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(listener.close)

        def answer():
            connection, _ = listener.accept()
            with connection:
                connection.recv(4096)
                connection.sendall(reply)

        threading.Thread(target=answer, daemon=True).start()
        previous, store.SERVICE_PORT = store.SERVICE_PORT, listener.getsockname()[1]
        self.addCleanup(setattr, store, "SERVICE_PORT", previous)

    def test_info_reads_the_named_answers(self):
        body = b"build\t8.2.0.2\n"
        self.serve(bytes((2, 1)) + len(body).to_bytes(6, "big") + body)
        self.assertEqual(store.info("127.0.0.1", "build"), {"build": "8.2.0.2"})

    def test_a_short_answer_is_an_error(self):
        self.serve(bytes((2, 1)) + (100).to_bytes(6, "big") + b"build\t8")
        with self.assertRaises(OSError):
            store.info("127.0.0.1", "build")


if __name__ == "__main__":
    unittest.main()
