"""The helper that compares feature tables must still catch real differences."""
import pytest

pl = pytest.importorskip("polars")
from test_features_golden import assert_same  # noqa: E402

inf, nan = float("inf"), float("nan")


@pytest.mark.parametrize("a, b", [([1.0], [1.0 + 1e-13]), ([inf, None, nan, -inf], [inf, None, nan, -inf])])
def test_same(a, b):
    assert_same(pl.DataFrame({"x": a}), pl.DataFrame({"x": b}))


@pytest.mark.parametrize("a, b", [([inf], [-inf]), ([nan], [None]), ([None], [nan]), ([1.0], [1.00001]),
                                  ([inf], [1e308]), ([nan], [1.0])])
def test_different(a, b):
    with pytest.raises(AssertionError):
        assert_same(pl.DataFrame({"x": a}, schema={"x": pl.Float64}), pl.DataFrame({"x": b}, schema={"x": pl.Float64}))
