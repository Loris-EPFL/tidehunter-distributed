"""Campaign set and offline plans of the KV campaign seal.

`seal.sh` seals the campaigns it is asked for and records every plan, gate line
and stage key of exactly that set. This module holds the naming, admission and
gate-line rules so the shell seal and its tests share one implementation.
"""
import manual_campaign

# The reviewed campaigns, in the order the seal records them.
CAMPAIGNS = ('five-owner', 'perf', 'native-twin', 'b-w1', 'b-w2', 'b-twin',
             'b-w3', 'b-w3-rehearsal', 'b-w4-k', 'b-w4-k-rehearsal',
             'b-w4-k-twin', 'b-w4-k-twin-k3', 'b-w4-paper-native',
             'b-w4-paper-dist', 'b-w4-paper-rehearsal')


def parse(selection=None):
    """The campaigns to seal, in reviewed order.

    `selection` is a space- or comma-separated string; empty or absent means all
    campaigns, which keeps the earlier seal behaviour.
    """
    if selection is None or not selection.strip():
        return list(CAMPAIGNS)
    names = selection.replace(',', ' ').split()
    unknown = [name for name in names if name not in CAMPAIGNS]
    if unknown:
        raise ValueError('unknown seal campaigns: ' + ', '.join(unknown))
    if len(set(names)) != len(names):
        raise ValueError('duplicate seal campaign')
    return [name for name in CAMPAIGNS if name in names]


def spec(name):
    """The exact submitted specification of one campaign."""
    if name == 'five-owner':
        return manual_campaign.two_tier_spec()
    if name == 'perf':
        return manual_campaign.perf_spec()
    if name == 'native-twin':
        return manual_campaign.native_twin_spec()
    if name in ('b-w1', 'b-w2', 'b-twin', 'b-w3', 'b-w3-rehearsal',
                'b-w4-k', 'b-w4-k-rehearsal', 'b-w4-k-twin',
                'b-w4-k-twin-k3',
                'b-w4-paper-native', 'b-w4-paper-dist', 'b-w4-paper-rehearsal'):
        return manual_campaign.campaign_b_spec(name.split('-', 1)[1])
    raise ValueError('unknown seal campaign: ' + name)


def plan(name):
    """The offline dry run of one campaign at the current recorded spend.

    Every campaign is admitted at the budget the seal reads, so a seal states the
    gate it actually passed. A completed run's older arithmetic is never replayed.
    """
    return manual_campaign.dry_run(spec(name))


def surcharges(names, six_host_cents, native_cents):
    """Per-campaign non-compute surcharge of the GO arguments."""
    return {name: (native_cents if name in ('native-twin', 'b-twin',
                                            'b-w4-paper-native', 'b-w4-k-twin',
                                            'b-w4-k-twin-k3')
                   else six_host_cents)
            for name in names}


def stage_key(name, stage_date):
    """Budget stage key of one campaign for this launch date."""
    if name not in CAMPAIGNS:
        raise ValueError('unknown seal campaign: ' + name)
    return name + '-' + stage_date


def gate_line(campaign):
    """The campaign-cap gate line of one admitted plan."""
    ceilings = campaign.get('ceilings_cents') or [campaign['ceiling_cents']]
    plan = ' + '.join('$%.2f' % (cents / 100) for cents in (campaign['spent_cents'], *ceilings))
    return ('%s = $%.2f <= $%.2f (cap $%.2f, watch stop $%.2f)' % (
        plan, campaign['total_cents'] / 100, campaign['limit_cents'] / 100,
        campaign['cap_cents'] / 100, campaign['watch_stop_cents'] / 100))
