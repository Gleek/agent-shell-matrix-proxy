"""Main bot implementation with handoff and relay logic."""

import asyncio
import base64
import re
from urllib.parse import quote, urlsplit
import logging
import json
import hashlib
import time
from pathlib import Path
from typing import Optional
from datetime import datetime, timedelta

import aiohttp
import markdown
from fastapi import FastAPI, HTTPException, Header
from pydantic import BaseModel
import uvicorn
from nio import AsyncClient, RoomEncryptedImage, RoomMessageText, RoomMessageUnknown, RoomCreateResponse, RoomVisibility, MatrixRoom
from nio.responses import LoginError, KeysQueryError, SyncError, SyncResponse
from nio.events.room_events import UnknownEvent

# E2E encryption (optional)
try:
    from nio import (
        KeyVerificationStart,
        KeyVerificationAccept,
        KeyVerificationKey,
        KeyVerificationMac,
        MegolmEvent,
        ToDeviceError,
        ToDeviceEvent,
        ToDeviceMessage,
    )
    from nio.events.to_device import UnknownToDeviceEvent
    from nio.crypto import Sas
    from nio.exceptions import LocalProtocolError
    from matrix_proxy_bot.cross_signing import (
        bootstrap_cross_signing,
        load_signing_keys,
        sign_master_key_with_device,
        sign_user_master_key,
        _inject_master_key_mac,
    )
    HAS_E2E = True
except ImportError:
    HAS_E2E = False
    logger = logging.getLogger(__name__)
    logger.warning(
        "E2E encryption not available. "
        "Install with: uv sync --extra e2e (requires libolm build deps)"
    )

from matrix_proxy_bot.config import Config
from matrix_proxy_bot.db import SessionDB

logger = logging.getLogger(__name__)


class _FakeVerificationEvent:
    """Minimal adapter so Sas can consume in-room verification event content."""

    def __init__(self, **kwargs):
        for k, v in kwargs.items():
            setattr(self, k, v)


# Request/Response models
class HandoffRequest(BaseModel):
    """Initiate handoff from agent-shell to Matrix."""
    session_id: str
    hostname: str
    webhook_url: str
    webhook_secret: str
    message: Optional[str] = None
    quiet_mode: bool = False
    ttl_seconds: Optional[int] = 14400  # Default 4 hours
    available_modes: Optional[list[str]] = None
    current_mode: Optional[str] = None
    available_models: Optional[list[str]] = None
    current_model: Optional[str] = None


class HandoffResponse(BaseModel):
    """Response to handoff request."""
    status: str
    room_id: str
    room_url: str
    session_id: str
    session_hash: str


class SessionRoute(BaseModel):
    room_id: str
    session_id: str


class TypingRequest(SessionRoute):
    typing: bool = True


class WebhookMessageRequest(SessionRoute):
    """Response message from agent-shell webhook."""
    response_text: Optional[str] = None
    format: Optional[str] = None  # plain, markdown, html
    formatted_body: Optional[str] = None
    action: Optional[str] = None  # for command responses


class SessionStatusResponse(BaseModel):
    """Session status query response."""
    room_id: str
    session_id: str
    session_hash: str
    hostname: str
    owner: str
    initiated_by: Optional[str]
    initiated_at: str
    webhook_url: str
    quiet_mode: bool
    last_message: Optional[str]
    handoff_expires_at: Optional[str]


class CommandParser:
    """Parse room messages for handoff commands."""
    
    COMMANDS = {
        "!return": ("handoff_end", "Hand session back to Emacs"),
        "!close": ("close_session", "Archive and close session"),
        "!status": ("session_status", "Show current session status"),
        "!help": ("help", "Show available commands"),
    }
    
    @classmethod
    def parse(cls, message: str) -> dict:
        """Parse message for commands. Returns {is_command, command, action, args, error?}"""
        message = message.strip()
        
        if not message.startswith("!"):
            return {"is_command": False, "raw": message}
        
        parts = message.split(None, 1)
        command = parts[0]
        args = parts[1].split() if len(parts) > 1 else []
        
        if command in cls.COMMANDS:
            action, desc = cls.COMMANDS[command]
            return {
                "is_command": True,
                "command": command,
                "action": action,
                "args": args,
                "raw": message
            }
        
        return {
            "is_command": True,
            "command": command,
            "action": None,
            "args": args,
            "raw": message,
            "error": f"Unknown command: {command}"
        }


class ProxyBot:
    """Matrix relay bot for agent-shell sessions."""

    def __init__(self, config: Config, db_path: Path):
        self.config = config
        self.db_path = db_path
        self.db = SessionDB(db_path)

        # Encryption store
        self.store_dir = Path.home() / ".agent-shell-matrix-proxy"
        self.store_dir.mkdir(exist_ok=True)
        self.store_path = self.store_dir / "nio_store"
        self.store_path.mkdir(parents=True, exist_ok=True)

        # Matrix client with E2E store
        self.client = AsyncClient(
            config.homeserver,
            config.user_id,
            device_id=config.device_id or None,
            store_path=str(self.store_path),
        )
        self.sync_task = None
        self.webhook_server = None
        self.ttl_task = None
        self.cross_signing_keys = None
        self.sas_in_progress: dict[str, Sas] = {}
        self.pending_verification_requests: dict[str, tuple[str, str]] = {}
        self.in_room_verifications: dict[str, tuple[str, str, str]] = {}

        # Per-room send queue for rate limiting
        self._send_queues: dict[str, asyncio.Queue] = {}
        self._send_tasks: dict[str, asyncio.Task] = {}
        self._send_interval = 0.5  # seconds between sends per room

        # FastAPI app for webhook server
        self.app = FastAPI(title="matrix-proxy-bot")
        self._setup_routes()

    def _setup_routes(self):
        """Set up FastAPI routes."""

        @self.app.post("/handoff", response_model=HandoffResponse)
        async def handoff(req: HandoffRequest, authorization: str = Header(None)):
            """Initiate handoff from agent-shell to Matrix."""
            if not self._validate_auth(authorization):
                raise HTTPException(status_code=401, detail="Unauthorized")
            
            logger.info(f"Handoff request: {req.hostname}-{req.session_id}")
            
            try:
                # Check if we already have a room for this session
                existing = await self.db.find_session_by_id(req.session_id, req.hostname)
                
                if existing:
                    # Reuse existing room
                    room_id = existing["room_id"]
                    session_hash = existing["session_hash"]
                    logger.info(f"Reusing existing room {room_id} for session {req.session_id}")
                    
                    # Always reinvite users on room reuse to ensure they can access it
                    for user_id in self.config.allowed_users:
                        try:
                            logger.info(f"Reinviting {user_id} to existing room {room_id}...")
                            await self.client.room_invite(room_id, user_id)
                            logger.info(f"Reinvite successful for {user_id}")
                        except Exception as invite_err:
                            logger.error(f"Reinvite failed for {user_id}: {invite_err}")
                    
                    # Update owner and refresh webhook details (may have changed)
                    await self.db.update_webhook(
                        room_id,
                        webhook_url=req.webhook_url,
                        webhook_secret=req.webhook_secret,
                        quiet_mode=req.quiet_mode,
                        ttl_seconds=req.ttl_seconds,
                        available_modes=req.available_modes,
                        current_mode=req.current_mode,
                        available_models=req.available_models,
                        current_model=req.current_model,
                        owner="matrix",
                    )
                else:
                    # Create new room — name is agent-{hostname}, with .N suffix if needed
                    session_hash = hashlib.sha256(req.session_id.encode()).hexdigest()[:8]
                    short_host = req.hostname.split(".")[0]
                    active_count = await self.db.count_active_sessions_for_host(req.hostname)
                    if active_count > 0:
                        room_name = f"agent-{short_host}.{active_count}"
                    else:
                        room_name = f"agent-{short_host}"
                    
                    initial_state = []
                    if HAS_E2E:
                        initial_state.append({
                            "type": "m.room.encryption",
                            "content": {"algorithm": "m.megolm.v1.aes-sha2"},
                        })

                    result = await self.client.room_create(
                        name=room_name,
                        topic=f"Agent shell session from {req.hostname}",
                        invite=self.config.allowed_users,
                        visibility=RoomVisibility.private,
                        initial_state=initial_state,
                    )
                    
                    if not isinstance(result, RoomCreateResponse):
                        logger.error(f"Room creation failed: {result}")
                        raise HTTPException(status_code=500, detail="Room creation failed")
                    
                    room_id = result.room_id
                    logger.info(f"Created room {room_id}")

                    # Sync to pick up room encryption state before sending
                    await self.client.sync(timeout=5000, sync_filter={"presence": {"types": []}})
                    
                    # Create session in DB
                    await self.db.create_session(
                        room_id=room_id,
                        session_id=req.session_id,
                        session_hash=session_hash,
                        hostname=req.hostname,
                        webhook_url=req.webhook_url,
                        webhook_secret=req.webhook_secret,
                        quiet_mode=req.quiet_mode,
                        ttl_seconds=req.ttl_seconds,
                        initiated_by=self.config.user_id,
                        available_modes=req.available_modes,
                        current_mode=req.current_mode,
                        available_models=req.available_models,
                        current_model=req.current_model,
                    )
                
                # Post initial message
                init_message = f"🔄 Session handed off from {req.hostname}"
                await self.send_to_room(room_id, init_message)
                
                # Post context as formatted markdown if provided
                if req.message:
                    logger.info(f"Context message: {len(req.message)} chars")
                    html = markdown.markdown(
                        req.message,
                        extensions=['fenced_code', 'tables'])
                    await self.send_to_room(
                        room_id, req.message, html,
                        "org.matrix.custom.html")
                
                # Build room URL
                room_url = f"https://element.io/#/room/{room_id}"
                
                return HandoffResponse(
                    status="handoff_started",
                    room_id=room_id,
                    room_url=room_url,
                    session_id=req.session_id,
                    session_hash=session_hash
                )
            
            except Exception as e:
                import traceback
                logger.error(f"Handoff error: {e}")
                logger.error(f"Traceback: {traceback.format_exc()}")
                raise HTTPException(status_code=500, detail=str(e))

        @self.app.post("/typing")
        async def set_typing(req: TypingRequest, authorization: str = Header(None)):
            """Set typing indicator in a Matrix room."""
            if not self._validate_auth(authorization):
                raise HTTPException(status_code=401, detail="Unauthorized")
            await self._require_active_route(req)
            try:
                result = await self.client.room_typing(req.room_id, req.typing, timeout=30000)
                logger.info(f"Typing indicator {req.typing} for {req.room_id}: {result}")
                return {"status": "ok"}
            except Exception as e:
                logger.warning(f"Typing indicator error: {e}")
                return {"status": "error", "detail": str(e)}

        @self.app.post("/webhook/message")
        async def webhook_message(req: WebhookMessageRequest, authorization: str = Header(None)):
            """Relay response from agent-shell back to Matrix."""
            if not self._validate_auth(authorization):
                raise HTTPException(status_code=401, detail="Unauthorized")
            
            logger.info(f"Webhook message for {req.room_id}")
            
            session = await self._require_active_route(req)
            
            try:
                # Command response (handoff_end, close_session, etc.)
                if req.action:
                    await self._handle_command_response(req.room_id, req.action)
                
                # Message response
                elif req.response_text:
                    # Use formatted_body if available, else wrap as [Agent] message
                    if req.formatted_body and req.format:
                        message = req.response_text
                        if not session.get("quiet_mode"):
                            await self.send_to_room(req.room_id, message, req.formatted_body, req.format)
                    else:
                        message = req.response_text
                        html = markdown.markdown(
                            message,
                            extensions=['fenced_code', 'tables'])
                        if not session.get("quiet_mode"):
                            await self.send_to_room(
                                req.room_id, message, html,
                                "org.matrix.custom.html")
                
                await self.db.touch(req.room_id)
                
                return {"status": "message_posted", "room_id": req.room_id}
            
            except Exception as e:
                logger.error(f"Webhook message error: {e}")
                raise HTTPException(status_code=500, detail=str(e))

        @self.app.get("/session/{room_id}", response_model=SessionStatusResponse)
        async def get_session(room_id: str, authorization: str = Header(None)):
            """Query session status."""
            if not self._validate_auth(authorization):
                raise HTTPException(status_code=401, detail="Unauthorized")
            
            session = await self.db.get_session(room_id)
            if not session:
                raise HTTPException(status_code=404, detail="Session not found")
            
            return SessionStatusResponse(
                room_id=session["room_id"],
                session_id=session["session_id"],
                session_hash=session["session_hash"],
                hostname=session["hostname"],
                owner=session["owner"],
                initiated_by=session["initiated_by"],
                initiated_at=session["initiated_at"],
                webhook_url=session["agent_shell_webhook_url"],
                quiet_mode=session["quiet_mode"],
                last_message=session["last_message_at"],
                handoff_expires_at=session["handoff_expires_at"]
            )

        @self.app.get("/sessions")
        async def list_sessions(authorization: str = Header(None)):
            """List all active sessions."""
            if not self._validate_auth(authorization):
                raise HTTPException(status_code=401, detail="Unauthorized")
            
            sessions = await self.db.list_sessions()
            return {
                "sessions": [
                    {
                        "room_id": s["room_id"],
                        "hostname": s["hostname"],
                        "owner": s["owner"],
                        "initiated_at": s["initiated_at"]
                    }
                    for s in sessions
                ],
                "total": len(sessions)
            }

    async def _require_active_route(self, route: SessionRoute) -> dict:
        session = await self.db.get_session(route.room_id)
        if not session or session["session_id"] != route.session_id or session["owner"] != "matrix":
            raise HTTPException(status_code=404, detail="Active session not found")
        return session

    def _validate_auth(self, auth_header: Optional[str]) -> bool:
        """Validate webhook authorization header."""
        if not auth_header:
            logger.debug("No authorization header provided")
            return False
        if auth_header.startswith("Bearer "):
            token = auth_header[7:]
            is_valid = token == self.config.webhook_secret
            if not is_valid:
                logger.debug("Auth validation failed: token mismatch")
            return is_valid
        logger.debug(f"Invalid auth format: {auth_header[:30]}...")
        return False

    async def start(self):
        """Start bot and webhook server."""
        self.config.validate()

        # Initialize database
        await self.db.initialize()

        # Matrix login
        if self.config.access_token:
            self.client.access_token = self.config.access_token
            # restore_login triggers loading of olm machine for E2EE
            self.client.restore_login(
                self.config.user_id,
                self.config.device_id,
                self.config.access_token,
            )
            logger.info(f"Restored login as {self.config.user_id} device {self.config.device_id}")
        else:
            logger.info("Logging in with password...")
            response = await self.client.login(
                self.config.password, device_name="matrix-proxy-bot"
            )
            if isinstance(response, LoginError):
                raise RuntimeError(f"Login failed: {response.message}")
            logger.info(f"Logged in. Access token: {self.client.access_token}")
            logger.info(f"Device ID: {self.client.device_id}")
            logger.info("Save these to .env to avoid re-login")

        # Set up encryption
        logger.info("Setting up E2E encryption...")
        await self._setup_encryption()

        # Initial sync to discover rooms and load device keys
        logger.info("Performing initial sync...")
        sync_filter = {"presence": {"types": []}}
        await self.client.sync(timeout=30000, sync_filter=sync_filter)
        logger.info(f"Discovered {len(self.client.rooms)} rooms")

        # Sign master key with device key (needs client_session from sync)
        if HAS_E2E and self.cross_signing_keys:
            try:
                await sign_master_key_with_device(self.client, self.cross_signing_keys)
            except Exception as e:
                logger.warning(f"sign_master_key_with_device error: {e}")

        # Register event callbacks
        # Wrapper to adapt callback signature with exception handling
        async def on_message(room, event):
            try:
                await self._handle_room_message(room.room_id, event)
            except Exception as e:
                logger.exception(f"Error handling room message: {e}")
        
        self.client.add_event_callback(on_message, RoomMessageText)
        self.client.add_event_callback(self._handle_matrix_image, RoomEncryptedImage)

        # Handle RoomMessageUnknown (verification requests arrive as this type)
        async def on_unknown_message(room, event):
            try:
                if HAS_E2E and isinstance(event, RoomMessageUnknown) and event.msgtype == "m.key.verification.request":
                    content = event.source.get("content", {})
                    await self._handle_in_room_verification(room, event.sender, event.event_id, content)
            except Exception as e:
                logger.exception(f"Error handling unknown message: {e}")

        self.client.add_event_callback(on_unknown_message, RoomMessageUnknown)

        # Register verification callbacks (E2E)
        if HAS_E2E:
            self.client.add_to_device_callback(self._on_to_device_verification, ToDeviceEvent)
            self.client.add_event_callback(self._on_room_verification, UnknownEvent)
            self.client.add_event_callback(self._on_megolm, MegolmEvent)

        # Start webhook server (runs in background)
        logger.info(
            f"Starting webhook server on {self.config.webhook_host}:{self.config.webhook_port}"
        )
        config = uvicorn.Config(
            self.app,
            host=self.config.webhook_host,
            port=self.config.webhook_port,
            log_level=self.config.log_level.lower(),
        )
        self.webhook_server = uvicorn.Server(config)
        asyncio.create_task(self.webhook_server.serve())

        # Start TTL scheduler (runs in background)
        logger.info("Starting TTL scheduler...")
        asyncio.create_task(self._ttl_scheduler())

        # Start Matrix sync loop as a background task too
        logger.info("Starting Matrix sync loop...")
        asyncio.create_task(self._sync_loop())

    async def _ttl_scheduler(self):
        """Background task to auto-return expired sessions."""
        while True:
            try:
                await asyncio.sleep(60)  # Check every 60s
                
                expired = await self.db.get_expired_sessions()
                for session in expired:
                    room_id = session["room_id"]
                    
                    logger.info(f"TTL expired for session {room_id}")
                    
                    # Notify agent-shell
                    try:
                        await self._call_webhook(
                            session,
                            {"action": "handoff_end", "reason": "ttl_expired"}
                        )
                    except Exception as e:
                        logger.error(f"Failed to notify webhook: {e}")
                    
                    # Return to Emacs
                    await self.db.set_owner(room_id, "emacs")
                    await self.send_to_room(room_id, "⏰ Session auto-returned to Emacs (TTL expired)")
            
            except Exception as e:
                logger.error(f"TTL scheduler error: {e}")
                await asyncio.sleep(5)

    # Sync loop backoff bounds (seconds).
    SYNC_BACKOFF_INITIAL = 1.0
    SYNC_BACKOFF_MAX = 60.0

    # status_code values that mean "stop retrying, the operator must intervene".
    _FATAL_AUTH_STATUS = frozenset({"M_UNKNOWN_TOKEN", "M_MISSING_TOKEN"})

    async def _sync_loop(self):
        """Sync with Matrix homeserver, listen for messages.

        Replaces nio's ``sync_forever`` which retries internally with no
        useful backoff: on M_UNKNOWN_TOKEN it spins, flooding the journal
        with thousands of 'next_batch is a required property' warnings per
        minute.

        Strategy:
          * Fatal auth failures → log + return; systemd RestartSec gives the
            operator a window to refresh MATRIX_ACCESS_TOKEN.
          * Other errors (network, 5xx, parse failures) → exponential
            backoff 1s → 60s, reset to 1s on the next successful sync.
        """
        logger.info("Starting sync loop...")
        backoff = self.SYNC_BACKOFF_INITIAL
        sync_filter = {"presence": {"types": []}}

        while True:
            try:
                response = await self.client.sync(
                    timeout=30000,
                    sync_filter=sync_filter,
                )
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception(
                    f"Sync raised exception: {e}; backing off {backoff:.1f}s"
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, self.SYNC_BACKOFF_MAX)
                continue

            if isinstance(response, SyncError):
                if (
                    response.status_code in self._FATAL_AUTH_STATUS
                    or response.soft_logout
                ):
                    logger.error(
                        "Matrix auth failed "
                        f"(status_code={response.status_code}, "
                        f"soft_logout={response.soft_logout}): "
                        f"{response.message}. "
                        "Refresh MATRIX_ACCESS_TOKEN and restart; exiting sync loop."
                    )
                    return

                logger.warning(
                    f"Sync error (status_code={response.status_code}): "
                    f"{response.message}; backing off {backoff:.1f}s"
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, self.SYNC_BACKOFF_MAX)
                continue

            if backoff != self.SYNC_BACKOFF_INITIAL:
                logger.info("Sync recovered; resetting backoff")
            backoff = self.SYNC_BACKOFF_INITIAL

    MAX_IMAGE_BYTES = 1024 * 1024

    def _accept_image_device(self, event: RoomEncryptedImage) -> bool:
        return event.verified

    async def _download_matrix_image(self, event: RoomEncryptedImage) -> bytes:
        """Fetch a bounded encrypted original from the configured homeserver."""
        media = urlsplit(event.url)
        server_name = self.config.user_id.split(":", 1)[1]
        if (media.scheme != "mxc" or media.netloc != server_name or media.query or media.fragment
                or not re.fullmatch(r"/[A-Za-z0-9_-]+", media.path)
                or not self.client.access_token):
            raise ValueError("Expected an authenticated local Matrix media ID")
        url = (f"{self.config.homeserver.rstrip('/')}/_matrix/client/v1/media/download/"
               f"{quote(server_name, safe='')}{media.path}")
        headers = {"Authorization": f"Bearer {self.client.access_token}"}
        timeout = aiohttp.ClientTimeout(total=15)
        async with aiohttp.ClientSession(timeout=timeout, auto_decompress=False) as client:
            async with client.get(url, headers=headers, allow_redirects=False) as response:
                if response.status != 200:
                    raise ValueError("Matrix media download failed")
                if response.content_length is not None and response.content_length > self.MAX_IMAGE_BYTES:
                    raise ValueError("Matrix image exceeds the size limit")
                ciphertext = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    if len(ciphertext) + len(chunk) > self.MAX_IMAGE_BYTES:
                        raise ValueError("Matrix image exceeds the size limit")
                    ciphertext.extend(chunk)
        from nio.crypto.attachments import decrypt_attachment

        return decrypt_attachment(bytes(ciphertext), event.key["k"], event.hashes["sha256"], event.iv)

    async def _handle_matrix_image(self, room: MatrixRoom, event: RoomEncryptedImage):
        """Forward one verified encrypted PNG/JPEG to the exact active Emacs route."""
        if (not room.encrypted or not event.decrypted
                or event.sender == self.config.user_id or event.sender not in self.config.allowed_users
                or not self._accept_image_device(event)):
            return
        room_id = room.room_id
        session = await self.db.get_session(room_id)
        if not session or session["owner"] != "matrix":
            return

        async def same_route():
            current = await self.db.get_session(room_id)
            return current and current["owner"] == "matrix" and all(
                current[key] == session[key] for key in (
                    "session_id", "agent_shell_webhook_url", "agent_shell_secret")
            )

        try:
            signature = {"image/png": b"\x89PNG\r\n\x1a\n",
                         "image/jpeg": b"\xff\xd8\xff"}.get(event.mimetype)
            size = event.source["content"].get("info", {}).get("size")
            if not signature or (size is not None and (
                    type(size) is not int or not 0 < size <= self.MAX_IMAGE_BYTES)):
                raise ValueError("Unsupported Matrix image type or size")
            image = await self._download_matrix_image(event)
            if not image.startswith(signature):
                raise ValueError("Matrix image does not match its declared type")
        except Exception:
            if await same_route():
                await self.send_to_room(room_id, "Image rejected: use a valid local PNG or JPEG up to 1 MiB.")
            return

        if not await same_route():
            return
        try:
            result = await self._call_webhook(session, {"action": "image", "image": {
                "mime_type": event.mimetype, "data": base64.b64encode(image).decode("ascii"),
            }})
            status = result.get("status")
        except Exception:
            status = "unknown"
        if status != "ok" and await same_route():
            notice = {
                "busy": "Image not sent: wait until the selected Emacs session is idle.",
                "unsupported": "Image not sent: the selected agent does not advertise image support.",
                "rejected": "Emacs rejected the image.",
            }.get(status, "Image delivery was not confirmed. Check Emacs before trying again.")
            await self.send_to_room(room_id, notice)

    async def _handle_room_message(self, room_id: str, event: RoomMessageText):
        """Handle incoming Matrix room message."""
        try:
            sender = event.sender
            body = event.body

            if sender == self.config.user_id or sender not in self.config.allowed_users:
                return

            logger.info(f"Matrix message in {room_id}: {body[:50]}...")

            # Get session
            session = await self.db.get_session(room_id)
            if not session:
                logger.debug(f"No session for {room_id}, ignoring message")
                return

            # Only relay if owner is 'matrix'
            if session["owner"] != "matrix":
                logger.debug(f"Session owner is {session['owner']}, not relaying")
                return

            # Check if message is a command
            parsed = CommandParser.parse(body)
            
            if parsed.get("is_command"):
                await self._handle_command(session, parsed)
            else:
                # Relay to agent-shell webhook
                await self._relay_to_webhook(session, body, sender)
                await self.db.touch(room_id)
        except Exception as e:
            logger.exception(f"Error handling room message in {room_id}: {e}")

    async def _handle_command(self, session: dict, parsed: dict):
        """Execute a command (built-in or dynamic mode/model)."""
        room_id = session["room_id"]
        try:
            if parsed.get("error"):
                # Check if it's a dynamic command before reporting error
                if await self._try_dynamic_command(room_id, session, parsed):
                    return
                await self.send_to_room(room_id, f"❌ {parsed['error']}")
                return

            action = parsed.get("action")
            
            if action == "handoff_end":
                await self._return_to_emacs(session)
            
            elif action == "close_session":
                await self._close_session(room_id)
            
            elif action == "session_status":
                await self._show_status(room_id)
            
            elif action == "help":
                await self._show_help(room_id)
        except Exception as e:
            logger.error(f"Command handler error: {e}", exc_info=True)

    async def _try_dynamic_command(self, room_id: str, session: dict, parsed: dict) -> bool:
        """Try to handle a dynamic mode or model command. Returns True if handled."""
        command = parsed.get("command", "")
        args = parsed.get("args", [])

        # Mode commands: !plan, !agent, !autopilot, etc.
        modes_json = session.get("available_modes")
        if modes_json:
            modes = json.loads(modes_json)
            mode_map = {m.lower(): m for m in modes}
            cmd_name = command.lstrip("!")
            if cmd_name in mode_map:
                await self._set_remote_mode(room_id, session, mode_map[cmd_name])
                return True

        # Model command: !model <name>
        if command == "!model":
            models_json = session.get("available_models")
            if not models_json:
                await self.send_to_room(room_id, "❌ No models available")
                return True
            models = json.loads(models_json)
            if not args:
                current = session.get("current_model") or "unknown"
                model_list = ", ".join(f"`{m}`" for m in models)
                html = (
                    f"Current model: <b>{current}</b><br>"
                    f"Available: {', '.join(f'<code>{m}</code>' for m in models)}"
                )
                await self.send_to_room(
                    room_id,
                    f"Current model: {current}\nAvailable: {model_list}",
                    html, "org.matrix.custom.html")
                return True
            target = args[0]
            # Allow partial match
            match = next((m for m in models if m.startswith(target) or target in m), None)
            if match:
                await self._set_remote_model(room_id, session, match)
            else:
                await self.send_to_room(room_id, f"❌ Unknown model: {target}")
            return True

        return False

    async def _set_remote_mode(self, room_id: str, session: dict, mode: str):
        """Send set_mode action to Emacs and confirm."""
        try:
            await self._call_webhook(
                session,
                {"action": "set_mode", "value": mode}
            )
            await self.db.update_current(room_id, mode=mode)
            await self.send_to_room(room_id, f"✓ Mode → {mode}")
        except Exception as e:
            logger.error(f"Failed to set mode: {e}")
            await self.send_to_room(room_id, f"❌ Failed to set mode: {str(e)[:100]}")

    async def _set_remote_model(self, room_id: str, session: dict, model: str):
        """Send set_model action to Emacs and confirm."""
        try:
            await self._call_webhook(
                session,
                {"action": "set_model", "value": model}
            )
            await self.db.update_current(room_id, model=model)
            await self.send_to_room(room_id, f"✓ Model → {model}")
        except Exception as e:
            logger.error(f"Failed to set model: {e}")
            await self.send_to_room(room_id, f"❌ Failed to set model: {str(e)[:100]}")

    async def _return_to_emacs(self, session: dict):
        """Return session to Emacs."""
        room_id = session["room_id"]

        # Notify agent-shell
        try:
            await self._call_webhook(
                session,
                {"action": "handoff_end"}
            )
        except Exception as e:
            logger.error(f"Failed to notify webhook: {e}")
            await self.send_to_room(room_id, "❌ Return could not be confirmed in Emacs")
            return

        # Update owner
        await self.db.set_owner(room_id, "emacs")
        await self.send_to_room(room_id, "✓ Session returned to Emacs")

    async def _close_session(self, room_id: str):
        """Close and archive session."""
        session = await self.db.get_session(room_id)
        if not session:
            return

        await self.db.set_owner(room_id, "emacs")
        await self.send_to_room(room_id, "🔒 Session closed and archived")

    async def _show_help(self, room_id: str):
        """Show available commands including dynamic ones."""
        session = await self.db.get_session(room_id)

        lines = [
            "<b>Commands</b>",
            "<code>!return</code> — Hand session back to Emacs",
            "<code>!close</code> — Archive session",
            "<code>!status</code> — Show session status",
            "<code>!help</code> — Show this help",
        ]
        plain = [
            "Commands",
            "!return  — Hand session back to Emacs",
            "!close   — Archive session",
            "!status  — Show session status",
            "!help    — Show this help",
        ]

        if session:
            modes_json = session.get("available_modes")
            if modes_json:
                modes = json.loads(modes_json)
                current = session.get("current_mode") or ""
                lines.append("")
                lines.append("<b>Modes</b>")
                plain.append("")
                plain.append("Modes")
                for m in modes:
                    marker = " ●" if m == current else ""
                    lines.append(f"<code>!{m.lower()}</code> — Switch to {m}{marker}")
                    plain.append(f"!{m.lower()}  — Switch to {m}{marker}")

            models_json = session.get("available_models")
            if models_json:
                lines.append("")
                lines.append("<code>!model &lt;name&gt;</code> — Switch model")
                plain.append("")
                plain.append("!model <name> — Switch model")

        html = "<br>".join(lines)
        await self.send_to_room(room_id, "\n".join(plain), html, "org.matrix.custom.html")

    async def _show_status(self, room_id: str):
        """Show session status."""
        session = await self.db.get_session(room_id)
        if not session:
            return

        expires_line = ""
        expires_html = ""
        if session["handoff_expires_at"]:
            expires = datetime.fromisoformat(session["handoff_expires_at"])
            time_left = (expires - datetime.utcnow()).total_seconds() / 60
            expires_line = f"\nExpires: {time_left:.0f}m"
            expires_html = f"<br>Expires: {time_left:.0f}m"

        mode_line = ""
        mode_html = ""
        if session.get("current_mode"):
            mode_line = f"\nMode: {session['current_mode']}"
            mode_html = f"<br>Mode: {session['current_mode']}"

        model_line = ""
        model_html = ""
        if session.get("current_model"):
            model_line = f"\nModel: {session['current_model']}"
            model_html = f"<br>Model: <code>{session['current_model']}</code>"

        status_text = (
            f"Session Status\n"
            f"Hostname: {session['hostname']}\n"
            f"Session: {session['session_hash']}\n"
            f"Owner: {session['owner']}"
            f"{mode_line}"
            f"{model_line}\n"
            f"Started: {session['initiated_at']}\n"
            f"Last message: {session['last_message_at']}"
            f"{expires_line}"
        )
        html = (
            f"<b>Session Status</b><br>"
            f"Hostname: {session['hostname']}<br>"
            f"Session: <code>{session['session_hash']}</code><br>"
            f"Owner: {session['owner']}"
            f"{mode_html}"
            f"{model_html}<br>"
            f"Started: {session['initiated_at']}<br>"
            f"Last message: {session['last_message_at']}"
            f"{expires_html}"
        )
        await self.send_to_room(room_id, status_text, html, "org.matrix.custom.html")

    async def _relay_to_webhook(self, session: dict, message: str, sender: str):
        """Relay user message to agent-shell webhook."""
        room_id = session["room_id"]
        notices = {
            "queued": "Added to the Agent Shell prompt queue.",
            "steering": "Steering requested.",
            "rejected": "Emacs rejected this prompt.",
        }
        unconfirmed = "Delivery was not confirmed. Check Emacs before trying again."
        try:
            response = await self._call_webhook(session, {"sender": sender, "message": message})
            status = response.get("status")
            notice = None if status == "ok" else notices.get(status, unconfirmed)
        except aiohttp.ClientResponseError as exc:
            logger.warning("Emacs prompt relay returned HTTP %s", exc.status)
            notice = "Emacs rejected this prompt." if exc.status in (400, 401, 404) else unconfirmed
        except Exception:
            logger.warning("Could not confirm Emacs prompt delivery", exc_info=True)
            notice = unconfirmed
        if notice:
            await self.send_to_room(room_id, notice)

    async def _handle_command_response(self, room_id: str, action: str):
        """Handle command response from webhook."""
        if action == "handoff_end":
            await self.db.set_owner(room_id, "emacs")
            await self.send_to_room(room_id, "✓ Session returned to Emacs")

    async def _call_webhook(self, session: dict, payload: dict) -> dict:
        """Call the webhook for this exact room and session (timeout after 5s)."""
        payload = {**payload, "room_id": session["room_id"], "session_id": session["session_id"]}
        headers = {
            "Authorization": f"Bearer {session['agent_shell_secret']}",
            "Content-Type": "application/json"
        }

        timeout = aiohttp.ClientTimeout(total=5)
        async with aiohttp.ClientSession(timeout=timeout) as client:
            async with client.post(session["agent_shell_webhook_url"], json=payload, headers=headers) as resp:
                resp.raise_for_status()
                return await resp.json()

    async def send_to_room(self, room_id: str, message: str, formatted_body: str = None, format_type: str = None):
        """Queue a message for rate-limited delivery to a Matrix room.
        
        Messages are coalesced if they arrive faster than the send interval.
        """
        if room_id not in self._send_queues:
            self._send_queues[room_id] = asyncio.Queue()
        await self._send_queues[room_id].put((message, formatted_body, format_type))
        # Start drain task if not running
        if room_id not in self._send_tasks or self._send_tasks[room_id].done():
            self._send_tasks[room_id] = asyncio.create_task(
                self._drain_send_queue(room_id))

    async def _drain_send_queue(self, room_id: str):
        """Drain the send queue for a room, coalescing rapid messages."""
        queue = self._send_queues[room_id]
        while True:
            # Get first message (block until available)
            msg, fmt_body, fmt_type = await queue.get()

            # Brief pause to let rapid follow-ups accumulate
            await asyncio.sleep(0.1)

            # Drain any queued messages and coalesce
            while not queue.empty():
                next_msg, next_fmt, next_fmt_type = queue.get_nowait()
                msg = msg + "\n" + next_msg
                if next_fmt:
                    # Combine HTML bodies
                    fmt_body = (fmt_body or "") + "\n" + next_fmt
                    fmt_type = fmt_type or next_fmt_type
                elif fmt_body:
                    # Prior message had HTML; wrap plain text addition
                    fmt_body = fmt_body + "\n<p>" + next_msg + "</p>"

            await self._send_to_room_now(room_id, msg, fmt_body, fmt_type)

            # Rate limit: wait before sending next
            await asyncio.sleep(self._send_interval)

            if queue.empty():
                break

    async def _send_to_room_now(self, room_id: str, message: str, formatted_body: str = None, format_type: str = None):
        """Send message to Matrix room immediately.
        
        If formatted_body and format_type are provided, sends as formatted message.
        Otherwise sends as plain text.
        """
        try:
            content = {
                "msgtype": "m.text",
                "body": message
            }
            
            # Add formatting if provided
            if formatted_body and format_type:
                content["formatted_body"] = formatted_body
                content["format"] = format_type
            
            resp = await self.client.room_send(
                room_id, "m.room.message", content,
                ignore_unverified_devices=True,
            )
            if hasattr(resp, 'event_id'):
                logger.debug(f"Sent to {room_id}: {message[:50]}...")
            else:
                logger.warning(f"room_send response: {resp}")
        except Exception as e:
            logger.error(f"Failed to send to {room_id}: {e}")

    async def _setup_encryption(self):
        """Set up E2E encryption (if available)."""
        if not HAS_E2E:
            logger.info("E2E encryption disabled (not installed)")
            return

        if not self.client.olm:
            logger.error("E2EE NOT enabled - ensure matrix-nio[e2e] is installed and store_path set")
            return

        try:
            # Upload device keys if needed
            if self.client.should_upload_keys:
                logger.info("Uploading initial device keys...")
                await self.client.keys_upload()

            # Bootstrap or load cross-signing keys
            seeds_path = self.store_dir / "cross_signing_seeds.json"
            if seeds_path.exists():
                self.cross_signing_keys = load_signing_keys(str(self.store_dir))
                logger.info("Loaded existing cross-signing keys")
            elif self.config.password:
                logger.info("Bootstrapping cross-signing keys...")
                self.cross_signing_keys = await bootstrap_cross_signing(
                    self.client, str(self.store_dir), self.config.password
                )
                logger.info("Cross-signing keys bootstrapped")
            else:
                logger.warning("No password configured — skipping cross-signing bootstrap")

            logger.info("E2E encryption ready")
        except Exception as e:
            logger.error(f"E2E setup error: {e}")

    async def _on_megolm(self, room: MatrixRoom, event: "MegolmEvent"):
        """Handle undecryptable messages by requesting the missing room key."""
        if event.sender == self.client.user_id:
            return
        logger.warning(
            "Unable to decrypt message from %s in %s (session %s). Requesting key.",
            event.sender, room.display_name, event.session_id,
        )
        try:
            await self._query_user_keys(event.sender)
        except Exception:
            pass
        try:
            resp = await self.client.request_room_key(event)
            if hasattr(resp, "message"):
                logger.warning("Room key request failed: %s", resp.message)
            else:
                logger.info("Room key requested for session %s", event.session_id)
        except LocalProtocolError:
            logger.debug("Room key already requested for session %s", event.session_id)
        except Exception as exc:
            logger.warning("Room key request error: %s", exc)

    async def _on_to_device_verification(self, event: "ToDeviceEvent"):
        """Handle SAS verification for E2E encryption.

        Implements the full request/ready/start/accept/key/mac/done flow.
        """
        if not HAS_E2E:
            return

        if not isinstance(
            event,
            (
                KeyVerificationStart,
                KeyVerificationAccept,
                KeyVerificationKey,
                KeyVerificationMac,
                UnknownToDeviceEvent,
            ),
        ):
            return

        # Handle events nio doesn't parse into typed classes
        if isinstance(event, UnknownToDeviceEvent):
            event_type = event.source.get("type")
            if event_type == "m.key.verification.request":
                await self._handle_verification_request(
                    event.sender, event.source.get("content", {})
                )
            elif event_type == "m.key.verification.ready":
                await self._handle_verification_ready(
                    event.sender, event.source.get("content", {})
                )
            elif event_type == "m.key.verification.done":
                tx_id = event.source.get("content", {}).get("transaction_id")
                if tx_id and tx_id in self.client.key_verifications:
                    sas = self.client.key_verifications[tx_id]
                    logger.info(
                        "✅ Verification done acknowledged by %s (%s)",
                        event.sender,
                        sas.other_olm_device.device_id,
                    )
            return

        tx_id = getattr(event, "transaction_id", None)
        if not tx_id or tx_id not in self.client.key_verifications:
            return

        sas = self.client.key_verifications[tx_id]

        if isinstance(event, KeyVerificationStart):
            logger.info(f"SAS verification start from {event.sender}")
            if not sas.we_started_it:
                try:
                    resp = await self.client.accept_key_verification(tx_id)
                    if isinstance(resp, ToDeviceError):
                        logger.warning(f"accept_key_verification failed: {resp}")
                except LocalProtocolError as exc:
                    logger.warning(f"Cannot accept verification: {exc}")

        elif isinstance(event, KeyVerificationKey):
            try:
                emoji = sas.get_emoji()
                formatted = " ".join([e[0] for e in emoji])
                logger.info(f"SAS EMOJIS: {formatted}")
                logger.info("Auto-confirming SAS match...")

                sas.accept_sas()
                mac_msg = sas.get_mac()

                if self.cross_signing_keys and "master" in self.cross_signing_keys:
                    _inject_master_key_mac(
                        sas, mac_msg.content, self.cross_signing_keys["master"], tx_id
                    )

                resp = await self.client.to_device(mac_msg)
                if isinstance(resp, ToDeviceError):
                    logger.warning(f"send MAC failed: {resp}")

                if sas.verified:
                    self.client.verify_device(sas.other_olm_device)
            except Exception as exc:
                logger.warning(f"SAS emoji confirmation error: {exc}")

        elif isinstance(event, KeyVerificationMac):
            if sas.verified:
                logger.info(
                    "✅ Device %s of %s verified!",
                    sas.other_olm_device.device_id,
                    event.sender,
                )
                self.client.verify_device(sas.other_olm_device)
                done_msg = ToDeviceMessage(
                    "m.key.verification.done",
                    event.sender,
                    sas.other_olm_device.device_id,
                    {"transaction_id": tx_id},
                )
                resp = await self.client.to_device(done_msg)
                if isinstance(resp, ToDeviceError):
                    logger.warning(f"verification done failed: {resp}")
                # Cross-sign the other side's master key
                if self.cross_signing_keys:
                    await sign_user_master_key(
                        self.client, self.cross_signing_keys, event.sender
                    )

    async def _handle_verification_request(self, sender: str, req: dict) -> None:
        """Handle incoming verification request — send ready response."""
        logger.info(f"Received verification request from {sender}")
        tx_id = req.get("transaction_id") or req.get("transactionId")
        other_device = req.get("from_device") or req.get("fromDevice")

        if not self.client or not self.client.olm:
            return
        if not tx_id or not other_device:
            logger.warning("Verification request missing fields: %s", list(req.keys()))
            return

        await self._query_user_keys(sender)
        device_store = self.client.device_store[sender]
        device = device_store.get(other_device)
        if not device:
            logger.warning("Verification request device not found for %s (%s)", sender, other_device)
            return

        self.pending_verification_requests[tx_id] = (sender, other_device)
        content = {
            "transaction_id": tx_id,
            "methods": ["m.sas.v1"],
            "from_device": self.client.device_id,
            "timestamp": int(time.time() * 1000),
        }
        msg = ToDeviceMessage("m.key.verification.ready", sender, other_device, content)
        response = await self.client.to_device(msg)
        if isinstance(response, ToDeviceError):
            logger.warning("Key verification ready failed for %s: %s", sender, response.message)

    async def _handle_verification_ready(self, sender: str, req: dict) -> None:
        """Handle verification ready — start SAS."""
        logger.info("Received verification ready from %s", sender)
        if not self.client or not self.client.olm:
            return
        tx_id = req.get("transaction_id") or req.get("transactionId")
        other_device = req.get("from_device") or req.get("fromDevice")
        if not tx_id or not other_device:
            logger.warning("Verification ready missing fields: %s", list(req.keys()))
            return
        if tx_id not in self.pending_verification_requests:
            logger.warning("Unexpected verification ready for tx_id %s", tx_id)
            return

        await self._query_user_keys(sender)
        device_store = self.client.device_store[sender]
        device = device_store.get(other_device)
        if not device:
            logger.warning("Verification ready device not found for %s (%s)", sender, other_device)
            return

        sas = Sas(
            self.client.user_id,
            self.client.device_id,
            self.client.olm.account.identity_keys["ed25519"],
            device,
            transaction_id=tx_id,
        )
        self.client.olm.key_verifications[tx_id] = sas
        response = await self.client.to_device(sas.start_verification())
        if isinstance(response, ToDeviceError):
            logger.warning("Key verification start failed for %s: %s", sender, response.message)
            return
        self.pending_verification_requests.pop(tx_id, None)

    async def _query_user_keys(self, user_id: str) -> None:
        """Query device keys for a user."""
        if not self.client or not self.client.olm:
            return
        self.client.olm.add_changed_users({user_id})
        try:
            response = await self.client.keys_query()
        except LocalProtocolError as exc:
            logger.debug("Key query skipped for %s: %s", user_id, exc)
        else:
            if isinstance(response, KeysQueryError):
                logger.warning("Key query failed for %s: %s", user_id, response.message)

    # ── In-room verification ────────────────────────────────────────────

    async def _on_room_verification(self, room: MatrixRoom, event: "UnknownEvent"):
        """Handle in-room SAS verification events."""
        event_type = event.type
        logger.debug("UnknownEvent: type=%s sender=%s", event_type, event.sender)

        if event.sender == self.client.user_id:
            return

        content = event.source.get("content", {})

        # Initial request comes as m.room.message with msgtype m.key.verification.request
        if event_type == "m.room.message" and content.get("msgtype") == "m.key.verification.request":
            await self._handle_in_room_verification(room, event.sender, event.event_id, content)
            return

        if not event_type.startswith("m.key.verification."):
            return

        relates_to = content.get("m.relates_to", {})
        if relates_to.get("rel_type") != "m.reference":
            return
        ref_event_id = relates_to.get("event_id")
        if not ref_event_id:
            return

        # If we haven't seen the request yet, register it now from the start event
        if ref_event_id not in self.in_room_verifications:
            from_device = content.get("from_device")
            if from_device and event_type == "m.key.verification.start":
                logger.info("Late-registering in-room verification from start event %s", ref_event_id)
                self.in_room_verifications[ref_event_id] = (room.room_id, event.sender, from_device)
            else:
                return

        room_id, sender, from_device = self.in_room_verifications[ref_event_id]
        if event.sender != sender:
            return

        logger.info("In-room verification event %s from %s", event_type, sender)

        if event_type == "m.key.verification.start":
            await self._handle_in_room_start(room_id, ref_event_id, sender, from_device, content)
        elif event_type == "m.key.verification.key":
            await self._handle_in_room_key(room_id, ref_event_id, content)
        elif event_type == "m.key.verification.mac":
            await self._handle_in_room_mac(room_id, ref_event_id, sender, content)
        elif event_type == "m.key.verification.done":
            logger.info("✅ In-room verification done acknowledged by %s", sender)
            self.in_room_verifications.pop(ref_event_id, None)
        elif event_type == "m.key.verification.cancel":
            logger.warning("In-room verification cancelled by %s: %s",
                           sender, content.get("reason", "unknown"))
            self.in_room_verifications.pop(ref_event_id, None)

    async def _handle_in_room_verification(
        self, room: MatrixRoom, sender: str, event_id: str, req: dict
    ) -> None:
        """Handle in-room m.key.verification.request → send ready."""
        logger.info("Received in-room verification request from %s (event %s)", sender, event_id)
        if not self.client or not self.client.olm:
            return

        from_device = req.get("from_device")
        if not from_device:
            logger.warning("In-room verification request missing from_device")
            return

        await self._query_user_keys(sender)
        try:
            device_store = self.client.device_store[sender]
        except KeyError:
            logger.warning("No device store for %s", sender)
            return
        device = device_store.get(from_device)
        if not device:
            logger.warning("Device %s not found for %s", from_device, sender)
            return

        self.in_room_verifications[event_id] = (room.room_id, sender, from_device)

        await self._send_room_verification_event(
            room.room_id,
            event_id,
            "m.key.verification.ready",
            {
                "methods": ["m.sas.v1"],
                "from_device": self.client.device_id,
            },
        )
        logger.info("Sent in-room verification ready for %s", event_id)

    async def _handle_in_room_start(
        self, room_id: str, ref_event_id: str, sender: str, from_device: str, content: dict
    ):
        """Handle in-room m.key.verification.start → create SAS, send accept+key."""
        logger.info("In-room start content keys: %s", list(content.keys()))
        logger.info("In-room start method: %s, protocols: %s", 
                     content.get("method"), content.get("key_agreement_protocols"))
        device = self.client.device_store[sender].get(from_device)
        if not device:
            logger.warning("Device %s not found for in-room start", from_device)
            return

        fake_event = _FakeVerificationEvent(
            sender=sender,
            transaction_id=ref_event_id,
            from_device=from_device,
            method=content.get("method", "m.sas.v1"),
            key_agreement_protocols=content.get("key_agreement_protocols", []),
            hashes=content.get("hashes", []),
            message_authentication_codes=content.get("message_authentication_codes", []),
            short_authentication_string=content.get("short_authentication_string", []),
            source={"content": content},
        )

        sas = Sas.from_key_verification_start(
            self.client.user_id,
            self.client.device_id,
            self.client.olm.account.identity_keys["ed25519"],
            device,
            fake_event,
        )

        if sas.canceled:
            logger.warning("In-room SAS canceled on start: %s (code: %s)", 
                          sas.cancel_reason, getattr(sas, 'cancel_code', 'unknown'))
            return

        logger.info("SAS created OK, state=%s, we_started=%s", sas.state, sas.we_started_it)

        self.client.olm.key_verifications[ref_event_id] = sas

        accept_msg = sas.accept_verification()
        accept_content = accept_msg.content
        accept_content.pop("transaction_id", None)
        await self._send_room_verification_event(
            room_id, ref_event_id, "m.key.verification.accept", accept_content
        )

        key_msg = sas.share_key()
        key_content = key_msg.content
        key_content.pop("transaction_id", None)
        await self._send_room_verification_event(
            room_id, ref_event_id, "m.key.verification.key", key_content
        )

    async def _handle_in_room_key(self, room_id: str, ref_event_id: str, content: dict):
        """Handle in-room m.key.verification.key → confirm emojis, send MAC."""
        sas = self.client.olm.key_verifications.get(ref_event_id)
        if not sas:
            logger.warning("No SAS for in-room key event %s", ref_event_id)
            return

        fake_event = _FakeVerificationEvent(
            sender=sas.other_olm_device.user_id,
            transaction_id=ref_event_id,
            key=content.get("key", ""),
        )
        sas.receive_key_event(fake_event)

        if sas.canceled:
            logger.warning("In-room SAS canceled on key: %s", sas.cancel_reason)
            return

        emoji = sas.get_emoji()
        formatted = " ".join([e[0] for e in emoji])
        logger.info("In-room SAS EMOJIS: %s", formatted)
        logger.info("Auto-confirming in-room SAS match...")

        sas.accept_sas()
        mac_msg = sas.get_mac()
        mac_content = mac_msg.content
        mac_content.pop("transaction_id", None)
        logger.info("MAC content before inject: keys=%s mac_keys=%s", 
                     mac_content.get("keys", "?"), list(mac_content.get("mac", {}).keys()))

        if self.cross_signing_keys and "master" in self.cross_signing_keys:
            _inject_master_key_mac(
                sas, mac_content, self.cross_signing_keys["master"], ref_event_id
            )

        logger.info("Sending MAC to room %s ref %s", room_id, ref_event_id)

        await self._send_room_verification_event(
            room_id, ref_event_id, "m.key.verification.mac", mac_content
        )

    async def _handle_in_room_mac(
        self, room_id: str, ref_event_id: str, sender: str, content: dict
    ):
        """Handle in-room m.key.verification.mac → verify device, send done."""
        sas = self.client.olm.key_verifications.get(ref_event_id)
        if not sas:
            logger.warning("No SAS for in-room mac event %s", ref_event_id)
            return

        fake_event = _FakeVerificationEvent(
            sender=sender,
            transaction_id=ref_event_id,
            mac=content.get("mac", {}),
            keys=content.get("keys", ""),
        )
        sas.receive_mac_event(fake_event)

        if sas.verified:
            logger.info(
                "✅ In-room device %s of %s verified!",
                sas.other_olm_device.device_id,
                sender,
            )
            self.client.verify_device(sas.other_olm_device)

            await self._send_room_verification_event(
                room_id, ref_event_id, "m.key.verification.done", {}
            )

            if self.cross_signing_keys:
                await sign_user_master_key(
                    self.client, self.cross_signing_keys, sender
                )
        elif sas.canceled:
            logger.warning("In-room SAS canceled on MAC: %s", sas.cancel_reason)

    async def _send_room_verification_event(
        self, room_id: str, ref_event_id: str, event_type: str, content: dict
    ):
        """Send a verification event in-room with m.relates_to reference."""
        content["m.relates_to"] = {
            "rel_type": "m.reference",
            "event_id": ref_event_id,
        }
        await self.client.room_send(
            room_id, event_type, content, ignore_unverified_devices=True
        )
