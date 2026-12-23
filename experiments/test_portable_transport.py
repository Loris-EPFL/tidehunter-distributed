import unittest

from portable_transport import (
    is_trusted,
    runtime_backend,
    select_backends,
    select_transports,
    transport_for_case,
    validate_transport,
)


class PortableTransportTests(unittest.TestCase):
    def test_research_labels_map_to_canonical_transport_and_runtime_kind(self):
        for label, kind in (('tidehunter_tcp', 'tcp'), ('tidehunter_tcp_trusted', 'tcp-trusted')):
            with self.subTest(label=label):
                self.assertEqual(transport_for_case(label), {'kind': kind})
                self.assertEqual(runtime_backend(label), 'tidehunter')
        self.assertEqual(transport_for_case('tcp'), {'kind': 'tcp'})
        self.assertEqual(runtime_backend('rocksdb'), 'rocksdb')

    def test_removed_transports_are_refused(self):
        for value in ({'kind': 'ofi', 'fabric': {'backend': 'verbs'}},
                      {'kind': 'tcp', 'security': 'trusted'}, {'kind': 'verbs'}, 'tcp'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate_transport(value)
        for label in ('tidehunter_verbs', 'tidehunter_verbs_native', 'fabric-tcp', 'efa'):
            with self.subTest(label=label), self.assertRaisesRegex(ValueError, 'unknown transport'):
                transport_for_case(label)

    def test_owner_transports_must_equal_the_coordinator(self):
        tcp, trusted = {'kind': 'tcp'}, {'kind': 'tcp-trusted'}
        self.assertTrue(is_trusted(trusted))
        self.assertFalse(is_trusted(tcp))
        self.assertEqual(select_transports(trusted, None, 2), [trusted, trusted])
        self.assertEqual(select_transports(trusted, [trusted], 1), [trusted])
        with self.assertRaisesRegex(ValueError, 'match the coordinator'):
            select_transports(trusted, [tcp], 1)
        with self.assertRaisesRegex(ValueError, 'match the coordinator'):
            select_transports(tcp, [tcp, trusted], 2)
        with self.assertRaisesRegex(ValueError, 'cover every owner'):
            select_transports(tcp, [tcp], 2)

    def test_backend_selection_uses_tracked_default_and_rejects_bad_subsets(self):
        configured = ['native', 'tidehunter_tcp', 'valkey_tcp']
        supported = {'native', 'tidehunter_tcp', 'tidehunter_tcp_trusted', 'valkey_tcp'}
        self.assertEqual(select_backends(None, configured, supported), configured)
        self.assertEqual(select_backends('valkey_tcp,native', configured, supported),
                         ['valkey_tcp', 'native'])
        for raw in ('', ',native', 'native,', 'native,native', 'unknown'):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                select_backends(raw, configured, supported)
        with self.assertRaisesRegex(ValueError, 'tracked config'):
            select_backends('tidehunter_tcp_trusted', configured, supported)
        for tracked in ([], ['native', 'native'], [{'kind': 'tidehunter'}]):
            with self.subTest(tracked=tracked), self.assertRaises(ValueError):
                select_backends(None, tracked, supported)


if __name__ == '__main__':
    unittest.main()
