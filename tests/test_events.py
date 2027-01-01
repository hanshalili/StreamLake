import json
import random
from datetime import UTC, datetime, timedelta
from itertools import islice, pairwise

import pytest

from streamlake.events import message, order_story
from streamlake.shop import happenings

NOON = datetime(2027, 1, 1, 12, tzinfo=UTC)


@pytest.fixture
def stories():
    rng = random.Random(1)
    return [order_story(NOON, rng) for _ in range(2000)]


def test_a_story_is_about_one_order_and_runs_forward_in_time(stories):
    for story in stories:
        assert len({event["order_id"] for event in story}) == 1
        assert [event["event_type"] for event in story[:2]] == ["order", "payment"]
        times = [event["event_time"] for event in story]
        assert times == sorted(times)
        assert times[0] == "2027-01-01T12:00:00.000Z"


def test_the_payment_is_for_the_whole_order(stories):
    for order, payment, *_ in stories:
        assert payment["amount"] == pytest.approx(order["quantity"] * order["unit_price"])


def test_nothing_is_shipped_before_it_is_paid(stories):
    failed = [story for story in stories if story[1]["status"] == "failed"]
    assert 60 < len(failed) < 140
    assert all(len(story) == 2 for story in failed)


def test_every_event_has_its_own_id(stories):
    ids = [event["event_id"] for story in stories for event in story]
    assert len(set(ids)) == len(ids)


def test_about_one_message_in_a_hundred_is_broken(stories):
    def is_whole(text):
        try:
            return "event_time" in json.loads(text)
        except json.JSONDecodeError:
            return False

    rng = random.Random(1)
    messages = [message(event, rng) for story in stories for event in story]
    broken = sum(not is_whole(text) for text in messages)
    assert 0.005 < broken / len(messages) < 0.015


def test_the_shop_tells_what_happens_when_it_happens():
    shop = happenings(orders_per_second=200, rng=random.Random(1))
    seen = [
        (datetime.fromisoformat(event["event_time"]), datetime.now(UTC))
        for event in islice(shop, 200)
    ]
    assert all(happened <= now < happened + timedelta(seconds=1) for happened, now in seen)
    assert all(first[0] <= second[0] for first, second in pairwise(seen))
