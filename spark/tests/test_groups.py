"""Conversion rapide pandas → dictionnaires, et lecture des positions Kafka."""

import math

import pandas as pd
import pytest

from darkfleet_spark import anomalies, gaps
from darkfleet_spark.groups import rows_of
from darkfleet_spark.runtime import total_offset

COLUMNS = ["mmsi", "sog", "nav_status", "ship_name"]


def frame():
    return pd.DataFrame({"mmsi": [230000001, 230000001], "sog": [10.5, None], "nav_status": [0, None],
                         "ship_name": ["A", None], "inutile": [1, 2]})


def test_same_values_as_the_pandas_conversion_it_replaces():
    expected = frame()[COLUMNS].to_dict("records")
    actual = list(rows_of([frame()], COLUMNS))
    assert pd.DataFrame(actual).equals(pd.DataFrame(expected))
    assert [type(v) for v in actual[0].values()] == [type(v) for v in expected[0].values()]
    assert math.isnan(actual[1]["sog"])


def test_all_batches_are_read_and_empty_ones_ignored():
    assert len(list(rows_of([frame(), frame().iloc[:0], frame()], COLUMNS))) == 4


def test_total_offset_adds_partitions():
    assert total_offset('{"ais.raw": {"0": 12, "1": 30}}') == 42
    assert total_offset(None) == 0


class FakeGroupState:
    """Imite GroupState : l'état passe par un tuple, comme dans Spark."""

    hasTimedOut, exists, get = False, False, None

    def update(self, values):
        self.get, self.exists = values, True

    def setTimeoutTimestamp(self, timestamp_ms):
        self.timeout = timestamp_ms

    def getCurrentWatermarkMs(self):
        return 0


def track(first_minute, minutes):
    return pd.DataFrame([{
        "mmsi": 230000001, "ts_ms": 10**12 + m * 60_000, "source": "live", "ship_name": None, "flag": None,
        "lat": 59.5 + m * 0.003, "lon": 25.0, "sog": 10.8, "nav_status": 0, "nearest_port": None, "dist_port_nm": 12.0,
    } for m in range(first_minute, first_minute + minutes)])


@pytest.mark.parametrize("handler, expected", [
    (anomalies.spark_handler, ["fenetre"] * 3), (gaps.make_handler(None), []),
])
def test_handlers_keep_their_state_from_one_batch_to_the_next(handler, expected):
    state, events = FakeGroupState(), []
    for start in range(0, 40, 5):
        for out in handler((230000001,), iter([track(start, 5)]), state):
            events += out.iloc[:, 0].tolist()
    assert events == expected
    assert state.exists and state.timeout > 10**12
