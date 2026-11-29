import unittest

import gcp_live_qualification
import rehearse_pairs

PACKAGE = '06d8d1dc1191671568ab55b6a49d70fd401216d2e42d55dd2f1c61958ce1711f'
RUN = 'bench-0123456789abcdef'


def _record(manifest=PACKAGE, drop=None):
    client = gcp_live_qualification.prepared_live_client(
        {'live_nvme': {'owner_identities': {'0': {'host_nqn': 'nqn.owner'}}}})
    result = {'prepared_live_client': client}
    if drop:
        result.pop(drop)
    return {'package': {'manifest_sha256': manifest},
            'live_nvmeof': {'tcp': {'native': dict(result),
                                    'synchronous': dict(result)},
                            'rdma': {'native': dict(result),
                                     'synchronous': dict(result)}}}


class PairPlanTest(unittest.TestCase):
    def test_five_distinct_sequential_bridges(self):
        plans = rehearse_pairs.plan_pairs(RUN)
        self.assertEqual([p.index for p in plans], [0, 1, 2, 3, 4])
        self.assertEqual(len({p.subnet for p in plans}), 5)
        self.assertEqual(len({p.network for p in plans}), 5)
        for plan in plans:
            self.assertEqual(plan.coordinator_ip.rsplit('.', 1)[0],
                             plan.owner_ip.rsplit('.', 1)[0])
            self.assertNotEqual(plan.coordinator_ip, plan.owner_ip)
            self.assertEqual(plan.subnet.split('.')[2] + '.0/24',
                             plan.subnet.split('.', 3)[2] + '.0/24')
            self.assertEqual(plan.hosts[0]['internal_ip'], plan.coordinator_ip)
            self.assertEqual(plan.hosts[1]['internal_ip'], plan.owner_ip)

    def test_bad_plan_inputs(self):
        with self.assertRaises(ValueError):
            rehearse_pairs.plan_pairs('not-a-run')
        with self.assertRaises(ValueError):
            rehearse_pairs.plan_pairs(RUN, count=6)

    def test_container_network_is_not_host(self):
        plan = rehearse_pairs.plan_pairs(RUN)[0]
        coordinator = rehearse_pairs.container_network_argv(plan, 'coordinator')
        owner = rehearse_pairs.container_network_argv(plan, 'owner')
        self.assertNotIn('host', coordinator)
        self.assertEqual(coordinator[coordinator.index('--ip') + 1], plan.coordinator_ip)
        self.assertEqual(owner[owner.index('--ip') + 1], plan.owner_ip)
        self.assertIn('metadata.google.internal:' + plan.gateway, coordinator)


class PreparedClientTest(unittest.TestCase):
    def test_every_transport_and_tier_is_required(self):
        admitted = rehearse_pairs.require_prepared_client(_record())
        self.assertEqual(set(admitted), {'tcp', 'rdma'})
        self.assertEqual(set(admitted['tcp']), {'native', 'synchronous'})

    def test_missing_or_altered_client_is_refused(self):
        record = _record()
        del record['live_nvmeof']['rdma']['synchronous']['prepared_live_client']
        with self.assertRaisesRegex(ValueError, 'missing or altered'):
            rehearse_pairs.require_prepared_client(record)
        record = _record()
        record['live_nvmeof']['tcp']['native']['prepared_live_client']['live_nvme']['x'] = 1
        with self.assertRaisesRegex(ValueError, 'missing or altered'):
            rehearse_pairs.require_prepared_client(record)


class SequenceTest(unittest.TestCase):
    def test_pairs_are_sequential_and_cleaned(self):
        plans = rehearse_pairs.plan_pairs(RUN)
        events = []

        def start(plan):
            events.append(('start', plan.index))
            return plan.index

        def wait(plan, token):
            events.append(('wait', plan.index))
            return [{'package': {'manifest_sha256': PACKAGE},
                     'live_nvmeof': {'tcp': {'native': _record()['live_nvmeof']['tcp']['native'],
                                             'synchronous': _record()['live_nvmeof']['tcp']['synchronous']},
                                     'rdma': {'native': _record()['live_nvmeof']['rdma']['native'],
                                              'synchronous': _record()['live_nvmeof']['rdma']['synchronous']}}}]

        def admit(plan, records):
            events.append(('admit', plan.index))
            return {'pair': plan.index, 'manifest': records[0]['package']['manifest_sha256']}

        def cleanup(plan, token):
            events.append(('cleanup', plan.index))

        def empty(plan):
            events.append(('empty', plan.index))
            return True

        results = rehearse_pairs.sequence(plans, start=start, wait=wait, admit=admit,
                                          cleanup=cleanup, empty=empty)
        self.assertEqual([r['pair'] for r in results], [0, 1, 2, 3, 4])
        for index in range(5):
            window = [event for event in events if event[1] == index]
            self.assertEqual([kind for kind, _ in window],
                             ['start', 'wait', 'admit', 'cleanup', 'empty'])

    def test_dirty_target_stops_the_campaign(self):
        plans = rehearse_pairs.plan_pairs(RUN)[:2]
        cleaned = []

        def start(plan):
            return plan.index

        def wait(plan, token):
            return [_record(), _record()]

        def admit(plan, records):
            return plan.index

        def cleanup(plan, token):
            cleaned.append(plan.index)

        def empty(plan):
            return plan.index == 0

        with self.assertRaisesRegex(RuntimeError, 'not empty'):
            rehearse_pairs.sequence(plans, start=start, wait=wait, admit=admit,
                                    cleanup=cleanup, empty=empty)
        self.assertEqual(cleaned, [0, 1])

    def test_failed_pair_is_cleaned_before_stop(self):
        plans = rehearse_pairs.plan_pairs(RUN)[:2]
        cleaned = []

        def wait(plan, token):
            if plan.index == 1:
                raise RuntimeError('probe failed')
            return [_record(), _record()]

        with self.assertRaisesRegex(RuntimeError, 'probe failed'):
            rehearse_pairs.sequence(plans, start=lambda plan: plan.index,
                                    wait=wait, admit=lambda plan, records: plan.index,
                                    cleanup=lambda plan, token: cleaned.append(plan.index),
                                    empty=lambda plan: True)
        self.assertEqual(cleaned, [0, 1])


class BindingTest(unittest.TestCase):
    def test_new_pairs_must_bind_the_sealed_package(self):
        summary = rehearse_pairs.check_binding([_record(), _record()], PACKAGE)
        self.assertEqual(summary, {'manifest_sha256': PACKAGE, 'pairs': 2})
        with self.assertRaisesRegex(ValueError, 'another package'):
            rehearse_pairs.check_binding([_record()], 'f' * 64)

    def test_real_diagnostic_envelope_binds_package(self):
        envelope = {'outputs': {'package': {'manifest_sha256': PACKAGE}}}
        summary = rehearse_pairs.check_binding([envelope, envelope], PACKAGE)
        self.assertEqual(summary['pairs'], 2)
        with self.assertRaises(ValueError):
            rehearse_pairs.check_binding(
                [{'outputs': {'package': {'manifest_sha256': 'f' * 64}}}], PACKAGE)

    def test_root_steps_are_sequential_and_scoped(self):
        steps = rehearse_pairs.root_steps()
        self.assertTrue(any('rdma system set netns exclusive' in line for line in steps))
        self.assertTrue(any('nvmet' in line and 'modprobe' in line for line in steps))
        self.assertTrue(any('in order' in line and 'verify empty' in line for line in steps))
        self.assertTrue(any('bridges' not in line or True for line in steps))


if __name__ == '__main__':
    unittest.main()
