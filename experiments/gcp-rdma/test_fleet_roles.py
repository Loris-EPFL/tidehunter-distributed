import unittest

import fleet_roles
import gcp_lease
import manual_campaign

BIG = 'z4m-highmem-32'
APP = 'z4m-highmem-16'


class FleetRoles(unittest.TestCase):
    def test_storage_hosts_take_their_own_type_and_the_quote_sums_them(self):
        spec = {'owner_hosts': 3, 'machine_type': APP, 'storage_machine_type': BIG,
                'reservation_hours': 1}
        types = fleet_roles.machine_types(spec)
        self.assertEqual(types, [APP, BIG, BIG, BIG])
        self.assertEqual(fleet_roles.shape(types),
                         {'instances': 4, 'vcpus': 112, 'local_ssds': 7, 'local_ssd_gib': 98000})
        _, compute, _ = manual_campaign.reservation_quote(spec, APP, seconds=3600)
        rates = manual_campaign.MACHINE_RATE_NANODOLLARS
        self.assertEqual(compute, -(-(rates[APP] + 3 * rates[BIG]) * 100 // 10**9))

    def test_second_application_machine_is_the_last_slot(self):
        spec = {'owner_hosts': 4, 'application_hosts': 2, 'storage_machine_type': BIG}
        self.assertEqual(fleet_roles.machine_types(spec), [APP, BIG, BIG, BIG, APP])
        with self.assertRaises(ValueError):
            fleet_roles.machine_types(dict(spec, application_hosts=3))

    def test_no_storage_host_shares_an_application_server(self):
        types = {'a0': APP, 's1': BIG, 's2': BIG, 's3': BIG, 'a4': APP}
        servers = {'a0': 'h1', 's1': 'h1', 's2': 'h2', 's3': 'h3', 'a4': 'h4'}
        self.assertEqual(fleet_roles.choose_roles(servers, types, APP, BIG, 1, 1),
                         ['a4', 's1', 's2', 's3'])
        self.assertIsNone(fleet_roles.choose_roles(servers, types, APP, BIG, 2, 1))
        self.assertIsNone(fleet_roles.choose_roles(
            dict(servers, s2='h1'), types, APP, BIG, 1, 1))

    def test_more_than_twelve_local_ssds_are_refused(self):
        quotas = [{'metric': name, 'limit': 10**9, 'usage': 0}
                  for name in ('CPUS', 'LOCAL_SSD_TOTAL_GB', 'INSTANCES')]
        valkey = fleet_roles.shape([APP, BIG, BIG, BIG])
        gcp_lease.check_quota(quotas, [valkey, fleet_roles.shape([APP] * 5)])
        with self.assertRaisesRegex(ValueError, 'SSDs'):
            gcp_lease.check_quota(quotas, [valkey, fleet_roles.shape([APP] * 6)])

    def test_more_than_twelve_machines_are_refused(self):
        quotas = [{'metric': name, 'limit': 10**9, 'usage': 0}
                  for name in ('CPUS', 'LOCAL_SSD_TOTAL_GB', 'INSTANCES')]
        four = fleet_roles.shape([APP] * 4)
        gcp_lease.check_quota(quotas, [four] * 3)
        with self.assertRaisesRegex(ValueError, 'machines'):
            gcp_lease.check_quota(quotas, [four] * 3 + [fleet_roles.shape([APP])])


if __name__ == '__main__':
    unittest.main()
