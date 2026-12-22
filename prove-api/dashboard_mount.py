# @repo: api
# @description: Serves the usage dashboard (the prove_dashboard package) at /api/dashboard/ and refreshes its data hourly
"""Serve the usage dashboard from the API's own Flask app.

The dashboard is the prove_dashboard package (../prove-dashboard, a
dependency of prove-api). It is served under /api/ so that the
prove.wmcloud.org relay, which forwards only /api/*, serves it too.

Its data, info.json, is regenerated from the usage records by info.py: once
at startup, then every PROVE_DASHBOARD_REFRESH_SECONDS, in a background
thread.

Environment overrides:
  PROVE_DASHBOARD_INFO              where info.json is kept (default: prove-api/info.json)
  PROVE_DASHBOARD_REFRESH_SECONDS   refresh interval (default 3600; 0 turns refreshing off)
"""
import logging
import os
import threading
import time
from pathlib import Path

logger = logging.getLogger(__name__)

DASHBOARD_URL = '/api/dashboard/'
DEFAULT_INFO = Path(__file__).resolve().parent / 'info.json'


def _refresh_loop(info_path, interval):
    try:
        from info import write_info
    except ImportError:
        from api.info import write_info
    while True:
        started = time.monotonic()
        try:
            write_info(info_path)
            logger.info('Dashboard data refreshed in %.1fs', time.monotonic() - started)
        except Exception:
            logger.exception('Dashboard data refresh failed; the page keeps the previous data')
        time.sleep(interval)


def mount_dashboard(app, url_base_pathname=DASHBOARD_URL):
    """Serve the dashboard from `app` and start refreshing its data.

    Returns the Dash app, or None. Any failure is logged and the API starts
    without the dashboard: it must never take the API down with it.
    """
    info_path = Path(os.environ.get('PROVE_DASHBOARD_INFO') or DEFAULT_INFO)
    try:
        from prove_dashboard import create_dashboard
        dash_app = create_dashboard(server=app, url_base_pathname=url_base_pathname,
                                    info_path=info_path)
    except Exception:
        logger.exception('Usage dashboard not served')
        return None

    interval = int(os.environ.get('PROVE_DASHBOARD_REFRESH_SECONDS', '3600'))
    if interval > 0:
        threading.Thread(target=_refresh_loop, args=(info_path, interval),
                         name='dashboard-refresh', daemon=True).start()
    return dash_app
