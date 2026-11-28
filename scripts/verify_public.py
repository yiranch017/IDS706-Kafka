"""Check the deployed dashboard's public HTTP entry point without credentials."""

import json
import time
from datetime import datetime, timezone
from urllib.error import URLError
from urllib.request import urlopen


BASE_URL = "http://apppulse-kafka-yiran.westus2.cloudapp.azure.com"


def main():
    deadline = time.monotonic() + 300
    while True:
        try:
            with urlopen(BASE_URL + "/_stcore/health", timeout=15) as response:
                health_status = response.status
                health = response.read().decode().strip()
            assert health_status == 200 and health == "ok", (health_status, health)
            with urlopen(BASE_URL + "/", timeout=15) as response:
                page_status = response.status
                html = response.read().decode()
            assert page_status == 200 and "streamlit" in html.lower()
            result = {
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "url": BASE_URL + "/",
                "health_status": health_status,
                "health_body": health,
                "dashboard_http_status": page_status,
                "streamlit_html_present": True,
                "scope": "Public HTTP health and HTML only; browser rendering and timed refresh require visual verification.",
            }
            print(json.dumps(result, indent=2), flush=True)
            return
        except (URLError, TimeoutError, AssertionError) as error:
            if time.monotonic() >= deadline:
                raise
            print(f"Waiting for public dashboard: {error}", flush=True)
            time.sleep(10)


if __name__ == "__main__":
    main()
