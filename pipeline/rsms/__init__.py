"""
RSMS Pipeline Package
=====================
Modular Python package for the RSMS classic pipeline.
Replaces the monolithic utilities notebook with proper imports.

Usage in notebooks:
    import sys, os
    _nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    _base = os.path.dirname(f"/Workspace{_nb}")
    if _base.endswith("/common"): _base = os.path.dirname(_base)
    if _base not in sys.path: sys.path.insert(0, _base)

    from rsms.transforms import transform_stands, transform_mounts
    from rsms.bronze import load_all_raw_tables_stream
    # ... etc.

Or for full backward compatibility:
    from rsms import *
"""

# Re-export everything for backward compatibility with %run "./utilities"
from rsms.schemas import *
from rsms.utils import *
from rsms.catalog import *
from rsms.streaming import *
from rsms.bronze import *
from rsms.silver import *
from rsms.transforms import *
from rsms.gold import *
from rsms.audit import *
from rsms.validate_bronze import *
from rsms.validate_silver import *
