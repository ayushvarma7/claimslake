import pytest

from clients.openfda import OpenFDAClient, to_ndc11


@pytest.mark.parametrize("given,want", [
    ("0002-3227-30", "00002322730"),   # 4-4-2
    ("50242-040-62", "50242004062"),   # 5-3-2
    ("60575-4112-1", "60575411201"),   # 5-4-1
    ("123-4", None), (None, None), ("abcd-123-12", None),
])
def test_to_ndc11(given, want):
    assert to_ndc11(given) == want


class Response:
    def __init__(self, status, body=None):
        self.status_code, self.body, self.headers = status, body, {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)

    def json(self):
        return self.body


class Session:
    def __init__(self, responses):
        self.responses = list(responses)

    def get(self, *args, **kwargs):
        return self.responses.pop(0)


def test_retries_then_pages():
    body = {"meta": {"results": {"total": 2}}, "results": [{}]}
    waits = []
    client = OpenFDAClient(Session([Response(429), Response(200, body), Response(200, body)]),
                           min_interval=0, sleep=waits.append)
    assert len(list(client.pages(limit=1))) == 2
    assert waits == [1.0]


def test_gives_up():
    client = OpenFDAClient(Session([Response(503)] * 3), min_interval=0, max_retries=2,
                           sleep=lambda _: None)
    with pytest.raises(RuntimeError):
        client.get("u")
