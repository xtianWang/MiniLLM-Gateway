import pytest

from minillm_gateway.bench import benchmark, percentile, summary, target
from minillm_gateway.models import TokenDetector


def test_percentile_interpolation():
    assert percentile([], 95) == 0
    assert percentile([3], 99) == 3
    assert percentile([10, 0], 50) == 5
    assert percentile([10, 0], 95) == 9.5


def test_fragmented_ttft():
    detector = TokenDetector()
    assert not detector.feed(
        b': ping\r\ndata: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
    )
    assert not detector.feed(b'data: {"choices":[{"delta":')
    assert detector.feed(b'{"content":"hi"}}]}\r\n\r\n')


@pytest.mark.anyio
@pytest.mark.parametrize("stream", [False, True])
async def test_self_contained(stream):
    async with target("", True, 2) as url:
        samples, elapsed = await benchmark(url, 2, 4, stream)
    assert [s.status for s in samples] == [200] * 4
    assert all((s.ttft is not None) == stream for s in samples)
    table = summary(samples, elapsed, stream)
    assert "Latency P99" in table
    assert ("TTFT P99" in table) == stream


@pytest.mark.anyio
async def test_interrupted_sse_is_an_error():
    import httpx

    from minillm_gateway.bench import measure

    def handle(request):
        return httpx.Response(
            200, content=b'data: {"choices":[{"delta":{"content":"a"}}]}\n\n'
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        sample = await measure(client, "http://mock/", 0, True)
    assert sample.status == 0
    assert sample.ttft is not None


def test_error_accounting():
    from minillm_gateway.bench import Sample

    samples = [Sample(status, 10, None) for status in (200, 429, 500, 502, 400, 0)]
    rows = dict(
        line.rsplit(maxsplit=1) for line in summary(samples, 2, True).splitlines()
    )
    assert rows["Total"] == "6"
    assert rows["Success"] == rows["429"] == "1"
    assert rows["Other errors"] == rows["5xx"] == "2"
    assert rows["RPS"] == "3.00"
    assert rows["TTFT P95 (ms)"] == "n/a"


@pytest.mark.parametrize("p, expected", [(0, 2), (100, 19)])
def test_percentile_endpoints(p, expected):
    assert percentile([7, 19, 2], p) == expected


@pytest.mark.parametrize("p", [-1, 101])
def test_percentile_rejects_invalid_rank(p):
    with pytest.raises(ValueError):
        percentile([1], p)
