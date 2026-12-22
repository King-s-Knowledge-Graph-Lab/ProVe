# @repo: api
# @description: Serves the usage dashboard (prove-dashboard/dashboard.py) from the API at /api/dashboard/
"""Serve the usage dashboard from the API's own Flask app.

The dashboard lives in prove-dashboard/dashboard.py, which is also what
gets published to Plotly Cloud, so it is loaded from there by path rather
than copied. It is served under /api/ so that the prove.wmcloud.org relay,
which forwards only /api/*, serves it too.

Environment overrides:
  PROVE_DASHBOARD_FILE  path to dashboard.py (default ../prove-dashboard/dashboard.py)
  PROVE_DASHBOARD_INFO  path to info.json    (default: next to dashboard.py)
"""
import importlib.util
import logging
import os
import sys
from pathlib import Path

logger = logging.getLogger(__name__)

DASHBOARD_URL = '/api/dashboard/'
DEFAULT_FILE = Path(__file__).resolve().parent.parent / 'prove-dashboard' / 'dashboard.py'


def mount_dashboard(app, url_base_pathname=DASHBOARD_URL):
    """Serve the dashboard from `app`. Returns the Dash app, or None.

    Any failure is logged and the API starts without the dashboard: it
    must never take the API down with it.
    """
    dashboard_file = Path(os.environ.get('PROVE_DASHBOARD_FILE') or DEFAULT_FILE)
    info_path = os.environ.get('PROVE_DASHBOARD_INFO') or dashboard_file.with_name('info.json')
    try:
        spec = importlib.util.spec_from_file_location('prove_dashboard', dashboard_file)
        module = importlib.util.module_from_spec(spec)
        # Dash locates its assets through sys.modules, so register it first.
        sys.modules['prove_dashboard'] = module
        spec.loader.exec_module(module)
        return module.create_dashboard(server=app, url_base_pathname=url_base_pathname,
                                       info_path=info_path)
    except Exception:
        sys.modules.pop('prove_dashboard', None)
        logger.exception('Usage dashboard not served (dashboard file: %s)', dashboard_file)
        return None
