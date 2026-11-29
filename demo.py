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
