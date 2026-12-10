import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from aiohttp import web
import pytest

from matrix_proxy_bot.bot import ProxyBot
from matrix_proxy_bot.config import Config

SENDER = "@phone:fixture.invalid"
ROOM = "!exact:fixture.invalid"
PNG = b"\x89PNG\r\n\x1a\n"


def event(**overrides):
    return SimpleNamespace(**{
        "sender": SENDER, "verified": True, "decrypted": True, "mimetype": "image/png",
        "url": "mxc://fixture.invalid/test", "source": {"content": {"info": {"size": 8}}},
        **overrides,
    })


@pytest.mark.asyncio
async def test_attachment_guards_before_download(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    bot = ProxyBot(Config(homeserver="http://127.0.0.1:1", user_id="@bot:fixture.invalid",
                          allowed_users=[SENDER]), tmp_path / "fixture.sqlite")
    session = {"room_id": ROOM, "owner": "matrix", "session_id": "selected",
               "agent_shell_secret": "fixture", "agent_shell_webhook_url": "http://127.0.0.1:1"}
    bot.db.get_session = AsyncMock(side_effect=lambda room: session if room == ROOM else None)
    bot._download_matrix_image = AsyncMock(return_value=PNG)
    bot._call_webhook = AsyncMock(return_value={"status": "ok"})
    bot.send_to_room = AsyncMock()
    try:
        authorized = SimpleNamespace(room_id=ROOM, encrypted=True)
        await bot._handle_matrix_image(authorized, event(sender="@other:fixture.invalid"))
        await bot._handle_matrix_image(authorized, event(verified=False))
        await bot._handle_matrix_image(authorized, event(decrypted=False))
        await bot._handle_matrix_image(SimpleNamespace(room_id=ROOM, encrypted=False), event())
        await bot._handle_matrix_image(SimpleNamespace(room_id="!other:fixture.invalid", encrypted=True), event())
        await bot._handle_matrix_image(authorized, event(source={"content": {"info": {"size": 1048577}}}))
        bot._download_matrix_image.assert_not_called()
        bot._call_webhook.assert_not_called()

        async def lost_attachment(_):
            session["owner"] = "emacs"
            return PNG
        bot._download_matrix_image.side_effect = lost_attachment
        await bot._handle_matrix_image(authorized, event())
        bot._call_webhook.assert_not_called()
    finally:
        await bot.client.close()


@pytest.mark.asyncio
async def test_authenticated_stream_cap_and_no_redirect(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    requested = []

    async def handler(request):
        requested.append(request.match_info["media"])
        assert request.headers["Authorization"] == "Bearer fixture"
        if request.match_info["media"] == "redirect":
            raise web.HTTPFound("/never")
        response = web.StreamResponse()
        await response.prepare(request)
        await response.write(b"too long")
        await response.write_eof()
        return response

    app = web.Application()
    app.router.add_get("/_matrix/client/v1/media/download/fixture.invalid/{media}", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    host, port = runner.addresses[0]
    bot = ProxyBot(Config(homeserver=f"http://{host}:{port}", user_id="@bot:fixture.invalid"),
                   tmp_path / "fixture.sqlite")
    bot.client.access_token = "fixture"
    bot.MAX_IMAGE_BYTES = 4
    try:
        with pytest.raises(ValueError, match="size limit"):
            await bot._download_matrix_image(event())
        with pytest.raises(ValueError, match="download failed"):
            await bot._download_matrix_image(event(url="mxc://fixture.invalid/redirect"))
        with pytest.raises(ValueError, match="local Matrix media"):
            await bot._download_matrix_image(event(url="mxc://different.invalid/test"))
        assert requested == ["test", "redirect"]
    finally:
        await bot.client.close()
        await runner.cleanup()
