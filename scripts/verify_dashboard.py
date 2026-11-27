"""Render the Streamlit app against the live database and exercise its filters."""

from streamlit.testing.v1 import AppTest


def main():
    app = AppTest.from_file("apppulse/dashboard.py", default_timeout=30).run()
    assert not app.exception, str(app.exception)
    assert not app.error, str(app.error)
    assert len(app.metric) == 4, "Expected four live summary values"
    assert len(app.get("arrow_vega_lite_chart")) >= 3, "Expected at least three rendered charts"
    app.sidebar.selectbox[0].select("android").run()
    assert not app.exception and not app.error
    assert len(app.metric) == 4
    app.sidebar.selectbox[0].select("All").run()
    assert not app.exception and not app.error
    assert len(app.get("arrow_vega_lite_chart")) >= 3
    print("Dashboard render and platform filter checks passed")


if __name__ == "__main__":
    main()
