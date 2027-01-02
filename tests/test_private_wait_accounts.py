"""Private messages of several accounts stay apart in the wait tools and the feed."""

import asyncio
import json
from types import SimpleNamespace

import pytest

from telegram_mcp import runtime
from telegram_mcp.tools import events

PERSON = 42


@pytest.fixture(autouse=True)
def two_accounts(monkeypatch, tmp_path):
    for variable in ("TELEGRAM_ALLOWED_CHAT_IDS", "TELEGRAM_BLOCKED_CHAT_IDS"):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.delenv("TELEGRAM_EVENT_FEED", raising=False)
    monkeypatch.setenv("TELEGRAM_EVENT_FEED_FILE", str(tmp_path / "feed.jsonl"))
    accounts = {"my_work": object(), "home": object()}
    monkeypatch.setattr(runtime, "clients", accounts)
    monkeypatch.setattr(events, "clients", accounts)
    monkeypatch.setattr(events, "_pending_msgs", {})
    monkeypatch.setattr(events, "_activity_event", None)
    monkeypatch.setattr(events, "_feed_task", None)
    return accounts


async def _receive(account, message_id, chat_id=PERSON):
    sender = SimpleNamespace(bot=False, is_self=False, username="vera", first_name="Vera")

    async def get_sender():
        return sender

    update = SimpleNamespace(
        is_private=True,
        chat_id=chat_id,
        message=SimpleNamespace(id=message_id),
        get_sender=get_sender,
    )
    await events._incoming_handler(account)(update)


async def _settled(**kwargs):
    return json.loads(await events.wait_for_settled_message(settle_ms=0, max_wait_ms=50, **kwargs))


@pytest.mark.asyncio
@pytest.mark.parametrize("chat", [{}, {"chat_id": PERSON}], ids=["any chat", "one chat"])
async def test_a_wait_on_one_account_ignores_the_others(chat):
    await _receive("home", 5)

    new = json.loads(await events.wait_for_new_message(timeout=0.05, account="my-work", **chat))
    assert new["event"] is False
    assert (await _settled(account="my-work", **chat))["event"] is False

    new = json.loads(await events.wait_for_new_message(timeout=0.05, account="home", **chat))
    assert [(c["account"], c["chat_id"]) for c in new["pending_chats"]] == [("home", PERSON)]
    burst = await _settled(account="home", **chat)
    assert (burst["account"], burst["last_message_id"]) == ("home", 5)


@pytest.mark.asyncio
async def test_one_person_writing_to_two_accounts_makes_two_bursts():
    await _receive("my_work", 900)
    await _receive("home", 5)
    await _receive("home", 6)

    new = json.loads(await events.wait_for_new_message(timeout=0.05))
    assert [(c["account"], c["count"]) for c in new["pending_chats"]] == [
        ("my_work", 1),
        ("home", 2),
    ]
    bursts = [await _settled(), await _settled()]
    assert [(b["account"], b["first_message_id"], b["last_message_id"]) for b in bursts] == [
        ("my_work", 900, 900),
        ("home", 5, 6),
    ]


@pytest.mark.asyncio
async def test_feed_lines_name_the_account():
    await _receive("home", 5)
    events._start_feed(settle_ms=0)
    try:
        for _ in range(50):
            await asyncio.sleep(0.02)
            if not events._pending_msgs:
                break
    finally:
        events._feed_task.cancel()

    [line] = events.feed_file_path().read_text(encoding="utf-8").splitlines()
    assert json.loads(line)["account"] == "home"


@pytest.mark.asyncio
async def test_an_unknown_account_is_refused():
    for wait in (
        events.wait_for_new_message(timeout=0, account="typo"),
        events.wait_for_settled_message(max_wait_ms=0, account="typo"),
    ):
        assert not (await wait).startswith("{")


@pytest.mark.asyncio
async def test_a_single_account_is_not_named(two_accounts):
    del two_accounts["my_work"]
    await _receive("home", 5)

    new = json.loads(await events.wait_for_new_message(timeout=0.05))
    assert "account" not in new["pending_chats"][0]
    assert "account" not in await _settled()
