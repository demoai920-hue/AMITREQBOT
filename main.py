import asyncio
import logging
import os

from dotenv import load_dotenv
from telethon import TelegramClient, events, functions, types, utils
from telethon.errors import (
    FloodWaitError,
    PeerFloodError,
    UserIsBlockedError,
    UserPrivacyRestrictedError,
)
from telethon.sessions import StringSession

load_dotenv()

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
STRING_SESSION = os.environ["STRING_SESSION"]

# This is the ONLY outgoing message. It is sent by the STRING_SESSION account.
INTRO_MESSAGE = "KITNE RUPEES KA LOSS HUA TUMHARA RECOVER KRNA CHAHTE HO???"

logging.basicConfig(
    format="%(asctime)s | %(name)s | %(levelname)s | %(message)s",
    level=logging.INFO,
    force=True,
)
logging.getLogger("telethon").setLevel(logging.INFO)
log = logging.getLogger("joinbot")

# The bot account only listens for join-request updates. It never sends messages.
bot = TelegramClient(StringSession(), API_ID, API_HASH)

# The user account is the only account that sends a private message.
user = TelegramClient(StringSession(STRING_SESSION), API_ID, API_HASH)

already_messaged: set[int] = set()
in_progress: set[int] = set()
SEQUENCE_SEMAPHORE = asyncio.Semaphore(1)


async def user_request(label: str, operation, attempts: int = 3):
    """Run a user-session request with reconnect and retry on transport errors."""
    last_error = None

    for attempt in range(1, attempts + 1):
        try:
            if not user.is_connected():
                log.warning(
                    "User session disconnected before %s; reconnecting (%s/%s)",
                    label,
                    attempt,
                    attempts,
                )
                await user.connect()
                if not user.is_connected():
                    raise ConnectionError("Telethon user client did not reconnect")

            return await operation()

        except (ConnectionError, OSError, asyncio.TimeoutError) as exc:
            last_error = exc
            log.warning(
                "User-session connection failed during %s (%s/%s): %s",
                label,
                attempt,
                attempts,
                exc,
            )
            try:
                await user.disconnect()
            except Exception as disconnect_exc:
                log.debug("Error while resetting user session: %s", disconnect_exc)

            if attempt < attempts:
                await asyncio.sleep(min(2 * attempt, 5))

    raise ConnectionError(
        f"User session stayed disconnected during {label} after {attempts} attempts"
    ) from last_error


async def resolve_user(user_id: int, peer):
    """Resolve the join requester using the user account."""
    try:
        return await user_request(
            f"resolve requester {user_id}",
            lambda: user.get_input_entity(user_id),
        )
    except ValueError:
        pass

    try:
        chat = await user_request(
            f"resolve join-request chat for {user_id}",
            lambda: user.get_input_entity(peer),
        )
        result = await user_request(
            f"fetch pending requester {user_id}",
            lambda: user(
                functions.messages.GetChatInviteImportersRequest(
                    peer=chat,
                    offset_date=0,
                    offset_user=types.InputUserEmpty(),
                    limit=100,
                    requested=True,
                )
            ),
        )
        for requester in result.users:
            if requester.id == user_id:
                return utils.get_input_user(requester)
    except Exception as exc:
        log.warning("Could not fetch pending requester %s: %s", user_id, exc)

    return None


async def send_only_userbot_message(user_id: int, target):
    """Send exactly one message from the user account; no bot messages are sent."""
    log.info("Sending the single userbot message to requester %s", user_id)
    await user_request(
        "send the single requester message",
        lambda: user.send_message(
            target,
            INTRO_MESSAGE,
            link_preview=False,
        ),
    )
    log.info("Single userbot message successfully sent to requester %s", user_id)


@bot.on(events.Raw(types.UpdateBotChatInviteRequester))
async def on_join_request(update):
    user_id = update.user_id

    if user_id in already_messaged or user_id in in_progress:
        return

    in_progress.add(user_id)
    log.info("Join request received from user_id=%s in %s", user_id, update.peer)

    try:
        async with SEQUENCE_SEMAPHORE:
            target = await resolve_user(user_id, update.peer)
            if target is None:
                log.warning(
                    "Could not resolve requester %s. Ensure the user-session account "
                    "is an admin and can view pending join requests.",
                    user_id,
                )
                return

            # Only the user-session account sends a message. The bot is listener-only.
            await send_only_userbot_message(user_id, target)
            already_messaged.add(user_id)
            await asyncio.sleep(1)

    except FloodWaitError as exc:
        log.warning(
            "Telegram FloodWait: required wait is %s seconds; message was not retried.",
            exc.seconds,
        )
    except (UserPrivacyRestrictedError, UserIsBlockedError):
        log.info("Requester %s does not accept private messages", user_id)
    except PeerFloodError:
        log.error(
            "Telegram limited the user account for messaging. Stopping this send."
        )
    except Exception:
        log.exception("Could not send the userbot message to requester %s", user_id)
    finally:
        in_progress.discard(user_id)


async def main():
    await user.connect()
    if not await user.is_user_authorized():
        raise SystemExit("STRING_SESSION is invalid or revoked.")

    await bot.start(bot_token=BOT_TOKEN)

    me_user = await user.get_me()
    me_bot = await bot.get_me()
    log.info(
        "Running. Listener bot: @%s | Only sender (user account) ID: %s",
        me_bot.username,
        me_user.id,
    )
    await bot.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
