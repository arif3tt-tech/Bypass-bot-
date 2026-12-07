import asyncio
import os
import re
from contextlib import asynccontextmanager
from typing import Optional
from urllib.parse import urlparse

import uvicorn
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field
from telethon import TelegramClient, events, utils
from telethon.sessions import StringSession


def env_required(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


API_ID = int(env_required("TG_API_ID"))
API_HASH = env_required("TG_API_HASH")
TG_SESSION = env_required("TG_SESSION")
TARGET_CHAT = env_required("TARGET_CHAT")  # Public group username, e.g. @my_group
SERVICE_KEY = env_required("SERVICE_KEY")

JOB_TIMEOUT_SECONDS = int(os.getenv("JOB_TIMEOUT_SECONDS", "900"))

client = TelegramClient(StringSession(TG_SESSION), API_ID, API_HASH)
job_lock = asyncio.Lock()
target_entity = None


class JobRequest(BaseModel):
    requestId: str = Field(min_length=3, max_length=100)
    shortLink: str = Field(min_length=8, max_length=2048)


class JobResponse(BaseModel):
    requestId: str
    status: str
    destinationUrl: Optional[str] = None
    telegramMessageId: Optional[int] = None
    error: Optional[str] = None


def is_http_url(value: str) -> bool:
    try:
        parsed = urlparse(value)
        return parsed.scheme in {"http", "https"} and bool(parsed.netloc)
    except Exception:
        return False


def extract_first_url(text: str) -> Optional[str]:
    if not text:
        return None
    for raw in re.findall(r"https?://[^\s<>\"']+", text, flags=re.I):
        url = raw.rstrip("),.!?;:'\"]}")
        if is_http_url(url):
            return url
    return None


def extract_bypassed_url(text: str) -> Optional[str]:
    if not text:
        return None
    match = re.search(r"Bypassed\s+Link\s*:\s*([\s\S]*)", text, flags=re.I)
    return extract_first_url(match.group(1) if match else "")


def normalize_url(value: str) -> str:
    return value.strip().rstrip("),.!?;:'\"]}").lower()


async def process_job(request_id: str, short_link: str) -> JobResponse:
    global target_entity
    async with job_lock:
        if target_entity is None:
            target_entity = await client.get_entity(TARGET_CHAT)

        loop = asyncio.get_running_loop()
        future: asyncio.Future[tuple[str, int]] = loop.create_future()
        sent_message_id: Optional[int] = None
        telegram_message_id: Optional[int] = None

        async def on_result_event(event):
            # The handler is installed BEFORE send_message, so a fast reply
            # cannot arrive in the gap that previously caused missed results.
            # For a public supergroup/channel, Telethon marks chat IDs with
            # -100..., while entity.id is the unmarked positive ID. Compare
            # against Telethon's marked peer ID instead of entity.id.
            if event.chat_id != utils.get_peer_id(target_entity):
                return
            message = event.message
            text = message.raw_text or ""
            if not message.is_reply:
                return

            # The result must reply to the exact message sent by this job.
            reply_to = await message.get_reply_message()
            if not reply_to or reply_to.id != sent_message_id:
                return

            # The quoted part and the result body should refer to the same
            # original short link. This prevents accepting another request's
            # Bypassed Link from the same group.
            quoted_text = reply_to.raw_text or ""
            normalized_short_link = normalize_url(short_link)
            all_text = f"{quoted_text}\n{text}"
            if normalized_short_link not in normalize_url(all_text):
                return

            destination = extract_bypassed_url(text)
            if destination and not future.done():
                future.set_result((destination, message.id))

        new_message_handler = events.NewMessage(chats=target_entity)
        edited_message_handler = events.MessageEdited(chats=target_entity)
        client.add_event_handler(on_result_event, new_message_handler)
        client.add_event_handler(on_result_event, edited_message_handler)
        try:
            sent = await client.send_message(target_entity, short_link)
            sent_message_id = sent.id
            telegram_message_id = sent.id
            destination_url, result_message_id = await asyncio.wait_for(
                future, timeout=JOB_TIMEOUT_SECONDS
            )
            return JobResponse(
                requestId=request_id,
                status="completed",
                destinationUrl=destination_url,
                telegramMessageId=result_message_id,
            )
        except asyncio.TimeoutError:
            return JobResponse(
                requestId=request_id,
                status="timeout",
                telegramMessageId=telegram_message_id,
                error=f"No matching Bypassed Link reply within {JOB_TIMEOUT_SECONDS} seconds",
            )
        except Exception as exc:
            return JobResponse(
                requestId=request_id,
                status="failed",
                telegramMessageId=telegram_message_id,
                error=str(exc)[:500],
            )
        finally:
            client.remove_event_handler(on_result_event, new_message_handler)
            client.remove_event_handler(on_result_event, edited_message_handler)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global target_entity
    await client.connect()
    if not await client.is_user_authorized():
        raise RuntimeError("TG_SESSION is not authorized. Create a valid StringSession first.")
    target_entity = await client.get_entity(TARGET_CHAT)
    yield
    await client.disconnect()


app = FastAPI(title="Telegram Userbot Worker", lifespan=lifespan)


@app.get("/health")
async def health():
    return {
        "ok": True,
        "telegramConnected": client.is_connected(),
        "targetChat": TARGET_CHAT,
        "busy": job_lock.locked(),
    }


@app.post("/job", response_model=JobResponse)
async def create_job(payload: JobRequest, x_service_key: str = Header(default="")):
    if x_service_key != SERVICE_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")
    if not is_http_url(payload.shortLink):
        raise HTTPException(status_code=400, detail="shortLink must be an http(s) URL")
    if job_lock.locked():
        raise HTTPException(status_code=409, detail="Another job is currently processing")
    return await process_job(payload.requestId, payload.shortLink)


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8080"))
    uvicorn.run("main:app", host="0.0.0.0", port=port)
