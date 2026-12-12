import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest import mock

import lab_storage
import provision_lab_image

ROOT = "/dev/nvme0n1p1 / btrfs rw,noatime,compress=zstd:1,subvolid=256,subvol=/@ 0 0"
HOME = "/dev/nvme0n1p1 /home btrfs rw,noatime,compress=zstd:1,subvolid=257,subvol=/@home 0 0"
LOOP = "/dev/loop0 /var/lib/th-reh/ext4 ext4 rw,relatime 0 0"
IMAGE = "/var/lib/th-reh/img/lab-ext4.img"
ANCESTORS = {"/": (256, True), "/var": (303, True), "/var/lib": (303, True),
             "/var/lib/th-reh": (256, True), "/var/lib/th-reh/img": (256, True),
             IMAGE: (258, False)}


def fake_stat(entries):
    """os.stat over a fixed inode table: path -> (inode, is directory)."""
    def stat_of(path):
        key = str(path)
        if key not in entries:
            raise FileNotFoundError(key)
        inode, directory = entries[key]
        mode = (stat.S_IFDIR if directory else stat.S_IFREG) | 0o644
        return os.stat_result((mode, inode, 1, 1, 0, 0, 0, 0, 0, 0))
    return stat_of


class MountTests(unittest.TestCase):
    def test_the_longest_target_wins(self):
        found = lab_storage.covering_mount(
            "/var/lib/th-reh/ext4/reh-t1/fixture", [ROOT, LOOP])
        self.assertEqual((found.target, found.source, found.fstype),
                         ("/var/lib/th-reh/ext4", "/dev/loop0", "ext4"))

    def test_an_escaped_space_in_a_target_is_decoded(self):
        found = lab_storage.covering_mount(
            "/tmp/a b/x", ["/dev/sda1 /tmp/a\\040b btrfs rw 0 0"])
        self.assertEqual(found.target, "/tmp/a b")


class SubvolumeTests(unittest.TestCase):
    def test_a_nested_subvolume_is_found_by_its_root_inode(self):
        root = lab_storage.subvolume_root(
            IMAGE, mounts=[ROOT], stat=fake_stat(ANCESTORS))
        self.assertEqual(root, Path("/var/lib/th-reh/img"))

    def test_a_non_btrfs_path_has_no_subvolume(self):
        self.assertIsNone(lab_storage.subvolume_root(
            IMAGE, mounts=["/dev/sdb1 / ext4 rw 0 0"], stat=fake_stat(ANCESTORS)))

    def test_snapper_configs_name_their_subvolume_roots(self):
        with tempfile.TemporaryDirectory() as directory:
            configs = Path(directory)
            (configs / "root").write_text('SUBVOLUME="/"\n')
            (configs / "home").write_text('SUBVOLUME="/home"\n')
            entries = dict(ANCESTORS)
            entries["/home"] = (256, True)
            roots = lab_storage.snapper_subvolumes(
                configs, mounts=[ROOT, HOME], stat=fake_stat(entries))
        self.assertEqual(roots, {Path("/"), Path("/home")})


class UnsnapshottedTests(unittest.TestCase):
    def configs(self, directory, subvolume):
        path = Path(directory)
        (path / "root").write_text(f'SUBVOLUME="{subvolume}"\n')
        return path

    def test_an_image_in_the_snapshotted_root_is_refused(self):
        entries = {"/": (256, True), "/srv": (303, True), "/srv/lab.img": (258, False)}
        with tempfile.TemporaryDirectory() as directory:
            configs = self.configs(directory, "/")
            with self.assertRaises(lab_storage.LabStorageError) as caught:
                lab_storage.require_unsnapshotted(
                    "/srv/lab.img", config_dir=configs, mounts=[ROOT],
                    stat=fake_stat(entries))
        message = str(caught.exception)
        self.assertIn("/srv/lab.img", message)
        self.assertIn("Snapper", message)

    def test_a_nested_subvolume_below_a_snapshotted_root_is_allowed(self):
        with tempfile.TemporaryDirectory() as directory:
            configs = self.configs(directory, "/")
            found = lab_storage.require_unsnapshotted(
                IMAGE, config_dir=configs, mounts=[ROOT], stat=fake_stat(ANCESTORS))
        self.assertEqual(found.target, "/")

    def test_a_snapshot_config_on_the_nested_subvolume_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            configs = self.configs(directory, "/var/lib/th-reh/img")
            with self.assertRaises(lab_storage.LabStorageError) as caught:
                lab_storage.require_unsnapshotted(
                    IMAGE, config_dir=configs, mounts=[ROOT],
                    stat=fake_stat(ANCESTORS))
        self.assertIn("/var/lib/th-reh/img", str(caught.exception))


class LoopTests(unittest.TestCase):
    def test_the_backing_file_of_a_loop_device_is_read(self):
        with tempfile.TemporaryDirectory() as sys_block:
            record = Path(sys_block) / "loop0" / "loop"
            record.mkdir(parents=True)
            (record / "backing_file").write_text(IMAGE + "\n")
            self.assertEqual(
                lab_storage.loop_backing_file("/dev/loop0", Path(sys_block)),
                Path(IMAGE))

    def test_a_kernel_escaped_space_in_the_backing_file_is_decoded(self):
        with tempfile.TemporaryDirectory() as sys_block:
            record = Path(sys_block) / "loop3" / "loop"
            record.mkdir(parents=True)
            (record / "backing_file").write_text("/var/lib/a\\x20b/lab.img\n")
            self.assertEqual(
                lab_storage.loop_backing_file("/dev/loop3", Path(sys_block)),
                Path("/var/lib/a b/lab.img"))

    def test_the_work_root_of_an_unmounted_loop_is_its_own_backing_path(self):
        self.assertEqual(
            lab_storage.image_backing_path("/w/reh", mounts=[ROOT]),
            Path("/w/reh"))


class FreeSpaceTests(unittest.TestCase):
    def test_a_run_below_its_floor_is_refused(self):
        with mock.patch("lab_storage.free_bytes",
                        return_value=10 * lab_storage.GIB):
            with self.assertRaises(lab_storage.LabStorageError) as caught:
                lab_storage.require_free_space(
                    "/w", 0, lab_storage.FREE_FLOOR_GIB * lab_storage.GIB)
        self.assertIn("must stay free", str(caught.exception))

    def test_the_floor_comes_from_the_environment(self):
        with mock.patch.dict(os.environ, {"TH_DISK_FLOOR_GIB": "31"}):
            self.assertEqual(lab_storage.free_floor_bytes(), 31 * lab_storage.GIB)


class ImageStorageTests(unittest.TestCase):
    def test_an_image_in_a_nested_subvolume_passes(self):
        with tempfile.TemporaryDirectory() as directory:
            configs = Path(directory)
            (configs / "root").write_text('SUBVOLUME="/"\n')
            with tempfile.TemporaryDirectory() as sys_block:
                record = Path(sys_block) / "loop0" / "loop"
                record.mkdir(parents=True)
                (record / "backing_file").write_text(IMAGE + "\n")
                with mock.patch("lab_storage.free_bytes",
                                return_value=500 * lab_storage.GIB):
                    backing, available = lab_storage.require_image_storage(
                        "/var/lib/th-reh/ext4", config_dir=configs,
                        mounts=[ROOT, LOOP], sys_block=Path(sys_block),
                        stat=fake_stat(ANCESTORS),
                        floor=20 * lab_storage.GIB)
        self.assertEqual(backing, Path(IMAGE))
        self.assertEqual(available, 500 * lab_storage.GIB)

    def test_an_image_on_the_snapshotted_root_is_refused(self):
        entries = {"/": (256, True), "/srv": (303, True),
                   "/srv/img": (303, True), "/srv/img/lab.img": (258, False)}
        with tempfile.TemporaryDirectory() as directory:
            configs = Path(directory)
            (configs / "root").write_text('SUBVOLUME="/"\n')
            with tempfile.TemporaryDirectory() as sys_block:
                record = Path(sys_block) / "loop0" / "loop"
                record.mkdir(parents=True)
                (record / "backing_file").write_text("/srv/img/lab.img\n")
                with self.assertRaises(lab_storage.LabStorageError):
                    lab_storage.require_image_storage(
                        "/srv/ext4", config_dir=configs,
                        mounts=[ROOT, "/dev/loop0 /srv/ext4 ext4 rw 0 0"],
                        sys_block=Path(sys_block), stat=fake_stat(entries))


class ProvisionTests(unittest.TestCase):
    def test_a_snapshotted_location_is_refused_before_creation(self):
        with tempfile.TemporaryDirectory() as directory:
            image = Path(directory) / "lab.img"
            configs = Path(directory) / "configs"
            configs.mkdir()
            (configs / "root").write_text('SUBVOLUME="/"\n')
            entries = {"/": (256, True), "/tmp": (303, True),
                       directory: (303, True), str(image): (258, False)}
            with self.assertRaises(lab_storage.LabStorageError) as caught:
                provision_lab_image.check(
                    image, 700 * lab_storage.GIB, config_dir=configs,
                    mounts=[ROOT], stat=fake_stat(entries))
            self.assertIn("Snapper", str(caught.exception))

    def test_a_size_the_backing_filesystem_cannot_hold_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            image = Path(directory) / "lab.img"
            configs = Path(directory) / "configs"
            configs.mkdir()
            (configs / "root").write_text('SUBVOLUME="/"\n')
            with mock.patch("lab_storage.free_bytes",
                            return_value=700 * lab_storage.GIB), \
                    mock.patch("lab_storage.free_floor_bytes",
                               return_value=20 * lab_storage.GIB):
                with self.assertRaises(lab_storage.LabStorageError):
                    provision_lab_image.check(
                        image, 690 * lab_storage.GIB, config_dir=configs,
                        mounts=[LOOP, "/dev/loop0 / ext4 rw 0 0"])

    def test_a_missing_image_directory_is_named(self):
        with self.assertRaises(lab_storage.LabStorageError) as caught:
            provision_lab_image.check(
                Path("/nonexistent-th-lab/lab.img"), 1)
        self.assertIn("/nonexistent-th-lab", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
