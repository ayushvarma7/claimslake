import pytest


@pytest.fixture(scope="session")
def spark():
    from claimslake.local import session

    s = session("claimslake-tests")
    yield s
    s.stop()
