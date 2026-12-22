# @repo: dashboard
# @description: Run the dashboard on its own for local development: python -m prove_dashboard [info.json]
import sys

from .app import create_dashboard

if __name__ == '__main__':
    info_path = sys.argv[1] if len(sys.argv) > 1 else 'info.json'
    print(f"Dashboard on http://127.0.0.1:8050 (data: {info_path})")
    create_dashboard(info_path=info_path).run(debug=True, host='127.0.0.1', port=8050)
