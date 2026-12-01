import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'producer'))
from producer import make_event_id, partition_key  # noqa: E402

BASE = dict(latitude=27.1, longitude=31.0, acq_date='2026-10-27',
            satellite='N', instrument='VIIRS')


def test_same_event_same_id():
    assert make_event_id({**BASE, 'acq_time': 52}) == make_event_id({**BASE, 'acq_time': '0052'})


def test_different_time_different_id():
    assert make_event_id({**BASE, 'acq_time': 52}) != make_event_id({**BASE, 'acq_time': 112})


def test_different_location_different_id():
    other = {**BASE, 'latitude': 27.2, 'acq_time': 52}
    assert make_event_id({**BASE, 'acq_time': 52}) != make_event_id(other)


def test_partition_key_groups_nearby_points():
    a = {'latitude': 27.1676, 'longitude': 31.0128}
    b = {'latitude': 27.1734, 'longitude': 31.0136}
    assert partition_key(a) == partition_key(b) == '27.2_31.0'
