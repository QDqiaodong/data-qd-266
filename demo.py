from pathlib import Path
from tempfile import TemporaryDirectory

from view import DemandView

with TemporaryDirectory() as tmp:
    path = Path(tmp) / 'demand.sqlite'
    view = DemandView(path)
    view.apply({'worker-1': ('batch', 4), 'worker-2': ('batch', 3), 'worker-3': ('live', 2)})
    print('Provision before:', view.eligible(5))
    view.apply({'worker-1': ('live', 4), 'worker-2': None})
    reopened = DemandView(path)
    print('Provision after reopen:', reopened.eligible(5))
    try:
        reopened.apply({'worker-3': None, 'invalid': ('live', 0)})
    except ValueError:
        print('Rejected batch leaves:', reopened.eligible(5))

with TemporaryDirectory() as tmp:
    path = Path(tmp) / 'demand.sqlite'
    view = DemandView(path)
    view.apply({'w1': ('back', 6), 'w2': ('old', 6), 'w3': ('stable', 2)})
    view.configure_capacity(15)

    # Allocate for old at 6, then its demand rises to 7.
    view.commit_plan(view.plan('old'))
    view.apply({'w2': ('old', 7)})
    old_plan = view.plan('old')
    stable_plan = view.plan('stable')

    # Publish back + old -> live while old demand is still visible.
    view.begin_rules({'back': 'live', 'old': 'live'})
    print('Backfill first batch:', view.backfill(1))
    print('Publish early:', view.publish_rules())
    while not view.backfill(2)['ready']:
        pass
    print('Publish:', view.publish_rules())
    print('Provision after publish:', view.eligible(1))

    view = DemandView(path)
    print('Old plan after publish:', view.commit_plan(old_plan))
    print('Stable plan after publish:', view.commit_plan(stable_plan))
    live_plan = view.plan('live')
    print('Live plan before release:', view.commit_plan(live_plan))
    print('Release old:', view.commit_plan(view.plan('old')))
    view = DemandView(path)
    print('Live plan retried after reopen:', view.commit_plan(live_plan))
    print('Live plan replayed:', view.commit_plan(live_plan))
    print('Allocation:', view.allocation())
