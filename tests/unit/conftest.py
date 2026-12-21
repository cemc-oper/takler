"""Prepare shared Hypothesis data before timing generated examples."""

from hypothesis import strategies as st


def pytest_runtest_setup(item):
    if item.get_closest_marker("hypothesis") is not None:
        # A cold UTF-8 table scan under coverage on Python 3.11 can take
        # longer than the input-generation budget. Validation is cached.
        st.text().validate()
