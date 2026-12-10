"""Defensive route contracts with an in-process bot and synthetic Matrix events."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio

from matrix_proxy_bot.bot import ProxyBot
from matrix_proxy_bot.config import Config


ROOM = "!fixture:example.invalid"
ALLOWED = "@allowed:example.invalid"
SESSION = "selected-session"


@pytest_asyncio.fixture
async def bot(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    fixture = ProxyBot(
        Config(homeserver="https://example.invalid", user_id="@bot:example.invalid",
               webhook_secret="fixture-bearer", allowed_users=[ALLOWED]),
        tmp_path / "fixture.sqlite",
    )
    await fixture.db.initialize()
    await fixture.db.create_session(
        room_id=ROOM, session_id=SESSION, session_hash="fixture", hostname="fixture",
        webhook_url="http://127.0.0.1:1/callback", webhook_secret="fixture-callback",
    )
    fixture._call_webhook = AsyncMock(return_value={"status": "ok"})
    fixture.send_to_room = AsyncMock()
    fixture.client.room_typing = AsyncMock()
    yield fixture
    await fixture.client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("body", ["fixture prompt", "!return"])
async def test_unlisted_sender_never_dispatches(bot, body):
    await bot._handle_room_message(ROOM, SimpleNamespace(sender="@other:example.invalid", body=body))
    bot._call_webhook.assert_not_awaited()
    bot.send_to_room.assert_not_awaited()
    assert await bot.db.get_owner(ROOM) == "matrix"


@pytest.mark.asyncio
async def test_authorized_prompt_and_return_use_selected_record(bot):
    await bot._handle_room_message("!other:example.invalid",
                                   SimpleNamespace(sender=ALLOWED, body="fixture prompt"))
    bot._call_webhook.assert_not_awaited()
    await bot._handle_room_message(ROOM, SimpleNamespace(sender=ALLOWED, body="fixture prompt"))
    record, payload = bot._call_webhook.await_args.args
    assert (record["room_id"], record["session_id"]) == (ROOM, SESSION)
    assert payload == {"sender": ALLOWED, "message": "fixture prompt"}

    bot._call_webhook.side_effect = RuntimeError("fixture callback rejected")
    await bot._handle_room_message(ROOM, SimpleNamespace(sender=ALLOWED, body="!return"))
    assert await bot.db.get_owner(ROOM) == "matrix"
    assert any("could not be confirmed" in call.args[1] for call in bot.send_to_room.await_args_list)

    bot._call_webhook.side_effect = None
    await bot._handle_room_message(ROOM, SimpleNamespace(sender=ALLOWED, body="!return"))
    assert await bot.db.get_owner(ROOM) == "emacs"


@pytest.mark.asyncio
async def test_callback_resolves_pair_from_stored_route(bot, monkeypatch):
    record = await bot.db.get_session(ROOM)
    calls = []

    @asynccontextmanager
    async def post(url, *, json, headers):
        calls.append((url, json, headers["Authorization"]))
        yield SimpleNamespace(raise_for_status=lambda: None, json=AsyncMock(return_value={"status": "ok"}))

    @asynccontextmanager
    async def transport(**kwargs):
        yield SimpleNamespace(post=post)

    monkeypatch.setattr("aiohttp.ClientSession", transport)
    await ProxyBot._call_webhook(bot, record, {"action": "handoff_end"})
    assert calls == [
        ("http://127.0.0.1:1/callback", {"action": "handoff_end", "room_id": ROOM, "session_id": SESSION},
         "Bearer fixture-callback"),
    ]


@pytest.mark.asyncio
async def test_room_reuse_refreshes_route_with_ownership(bot):
    await bot.db.set_owner(ROOM, "emacs")
    await bot.db.update_webhook(ROOM, "http://127.0.0.1:2/callback", "updated", owner="matrix")
    record = await bot.db.get_session(ROOM)
    assert (record["owner"], record["agent_shell_webhook_url"], record["agent_shell_secret"]) == (
        "matrix", "http://127.0.0.1:2/callback", "updated",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint, content", [
    ("/typing", {"typing": True}),
    ("/webhook/message", {"response_text": "fixture reply"}),
])
async def test_outbound_http_requires_exact_active_route(bot, endpoint, content):
    route = {"room_id": ROOM, "session_id": SESSION}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=bot.app),
                                 base_url="http://fixture.invalid",
                                 headers={"Authorization": "Bearer fixture-bearer"}) as api:
        for changed, status in [
            ({"room_id": ROOM}, 422),
            ({**route, "room_id": "!else:example.invalid"}, 404),
            ({**route, "session_id": "other"}, 404),
        ]:
            response = await api.post(endpoint, json={**content, **changed})
            assert response.status_code == status
        bot.send_to_room.assert_not_awaited()
        bot.client.room_typing.assert_not_awaited()
        assert (await api.post(endpoint, json={**content, **route})).status_code == 200
        await bot.db.set_owner(ROOM, "emacs")
        assert (await api.post(endpoint, json={**content, **route})).status_code == 404
        sink = bot.client.room_typing if endpoint == "/typing" else bot.send_to_room
        sink.assert_awaited_once()
