# Merchant bot: the whole bot in one file
import asyncio
from collections import deque
import base64
import io
import os
import random
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from datetime import time as clock
from pathlib import Path

import aiohttp
import discord
import psutil
from discord import app_commands
from discord.ext import tasks
from dotenv import load_dotenv
from PIL import Image, ImageDraw, ImageFont
from pymongo import AsyncMongoClient, ReturnDocument, UpdateOne
from pymongo.errors import DuplicateKeyError


# ==================== database
balances = None
logs = None
purchases = None
panels = None
stock = None
settings = None
counters = None
autopay = None
tickets = None
database = blacklist = daily = shop_orders = None
STARTED = time.time()


async def connect(uri):
    global balances, logs, purchases, panels, stock, settings, counters, autopay, tickets, database, blacklist, daily, shop_orders
    client = AsyncMongoClient(uri)
    await client.admin.command("ping")
    database = client["merchant"]
    balances = database["balances"]
    logs = database["logs"]
    purchases = database["purchases"]
    panels = database["panels"]
    stock = database["stock"]
    settings = database["settings"]  # ids of the channels and roles the bot made
    counters = database["counters"]  # log numbers: #001, #002...
    autopay = database["autopay"]  # items waiting to be bought automatically
    tickets = database["tickets"]
    blacklist = database["blacklist"]
    daily = database["daily"]  # gifts and trades used per person per day
    shop_orders = database["shop_orders"]
    await blacklist.create_index([("guildId", 1), ("userId", 1)], unique=True)
    await daily.create_index([("guildId", 1), ("userId", 1), ("day", 1)], unique=True)
    # a trade cut off by a restart must not leave items locked
    await purchases.update_many({"held": True}, {"$set": {"redeemed": False}, "$unset": {"held": ""}})
    await autopay.create_index([("guildId", 1), ("userId", 1), ("item", 1)], unique=True)
    await stock.create_index([("guildId", 1), ("period", 1), ("item", 1)], unique=True)
    # One balance per person per server, never duplicates
    await balances.create_index([("guildId", 1), ("userId", 1)], unique=True)


# Owner sets an exact balance. Returns (old balance, has infinite RC)
async def set_balance(guild_id, user_id, amount, by_id):
    key = {"guildId": str(guild_id), "userId": str(user_id)}
    before = await balances.find_one_and_update(
        key, {"$set": {"rc": amount}}, upsert=True,
        return_document=ReturnDocument.BEFORE) or {}
    old = before.get("rc", 0)
    await write_log(key, amount - old, amount, by_id)
    return old, before.get("infinite", False)


# Sets RC to 0 and turns infinite off, for one person or the whole server
async def reset_rc(guild_id, by_id, user_id=None):
    key = {"guildId": str(guild_id)}
    if user_id:
        key["userId"] = str(user_id)
    result = await balances.update_many(key, {"$set": {"rc": 0, "infinite": False}})
    await write_log({**key, "reset": True}, 0, 0, by_id)
    return result.matched_count


async def set_infinite(guild_id, user_id, enabled, by_id):
    key = {"guildId": str(guild_id), "userId": str(user_id)}
    row = await balances.find_one_and_update(
        key, {"$set": {"infinite": enabled}, "$setOnInsert": {"rc": 0}},
        upsert=True, return_document=ReturnDocument.AFTER)
    await write_log({**key, "infinite": enabled}, 0, row["rc"], by_id)


# History of every change, so you can check who did what
async def write_log(key, amount, new_balance, by_id):
    try:
        await logs.insert_one({**key, "amount": amount, "newBalance": new_balance,
                               "byId": str(by_id), "at": datetime.now(timezone.utc)})
    except Exception as error:
        print("Log failed:", error)


# The daily limit resets at midnight UTC
def today():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


# Returns (balance, amount already given today, has infinite RC)
async def get_wallet(guild_id, user_id, api=True):
    row = await balances.find_one({"guildId": str(guild_id), "userId": str(user_id)}) or {}
    sent = row.get("dailySent", 0) if row.get("dailyDate") == today() else 0
    rc, infinite = row.get("rc", 0), row.get("infinite", False)
    if api and use_api() and not infinite:
        try:
            rc += await api_balance(user_id)
        except ShopError as error:  # crusher is down: merchant coins still work
            print(error)
    return rc, sent, infinite


# Moves RC between two people. Returns the sender's new balance ("∞" if infinite),
# or None if they don't have enough or would pass the daily limit.
async def transfer_rc(guild_id, from_id, to_id, amount, limit):
    if amount <= 0 or (from_id == to_id and not is_owner(from_id)):
        return None
    day = today()
    sender = {"guildId": str(guild_id), "userId": str(from_id)}
    receiver = {"guildId": str(guild_id), "userId": str(to_id)}

    # Owners and infinite RC: nothing is taken and there's no daily limit
    infinite = (await get_wallet(guild_id, from_id))[2]
    if infinite or is_owner(from_id):
        received = await balances.find_one_and_update(
            receiver, {"$inc": {"rc": amount}}, upsert=True,
            return_document=ReturnDocument.AFTER)
        await write_log(receiver, amount, received["rc"], from_id)
        return "∞" if infinite else (await get_wallet(guild_id, from_id))[0]
    if amount > limit:
        return None

    # Merchant coins are spent first, and the crusher coins pay the rest
    await balances.update_one(sender, {"$setOnInsert": {"rc": 0}}, upsert=True)
    have = {"$max": [{"$ifNull": ["$rc", 0]}, 0]}
    # Check and take in one step, so spam-clicking can't spend the same RC twice
    row = await balances.find_one_and_update(
        {**sender,
         "$or": [{"dailyDate": {"$ne": day}}, {"dailySent": {"$lte": limit - amount}}]},
        [{"$set": {"taken": {"$min": [have, amount]}}},
         {"$set": {
             "rc": {"$subtract": [{"$ifNull": ["$rc", 0]}, "$taken"]},
             "dailySent": {"$cond": [{"$eq": ["$dailyDate", day]},
                                     {"$add": ["$dailySent", amount]}, amount]},
             "dailyDate": day,
         }}],
        return_document=ReturnDocument.AFTER,
    )
    if row is None:
        return None
    local = row["taken"]
    remote = amount - local
    give_back = {"$inc": {"rc": local, "dailySent": -amount}}

    order, pending = uuid.uuid4().hex, None
    try:
        if remote:
            charged = False
            if use_api():
                pending = {"_id": order, "userId": str(from_id), "amount": remote,
                           "at": datetime.now(timezone.utc)}
                await shop_orders.insert_one(pending)
                charged, _ = await api_change("purchase", from_id, remote, order, "RC transfer")
            if not charged:
                if pending:
                    await shop_orders.delete_one({"_id": order})
                await balances.update_one(sender, give_back)
                return None
            await shop_orders.delete_one({"_id": order})
        received = await balances.find_one_and_update(
            receiver, {"$inc": {"rc": amount}}, upsert=True,
            return_document=ReturnDocument.AFTER)
    except Exception:
        # Give it back if the other person couldn't be paid
        await balances.update_one(sender, give_back)
        if pending:
            try:
                await shop_orders.update_one({"_id": order}, {"$setOnInsert": pending}, upsert=True)
                await undo_order(pending)
            except Exception as error:  # settle_orders tries again later
                print(f"Order {order} still needs a refund:", error)
        raise

    await write_log(sender, -amount, row["rc"], from_id)
    await write_log(receiver, amount, received["rc"], from_id)
    return (await get_wallet(guild_id, from_id))[0]


# ==================== shop: settings and text commands
PREFIX = "m"


trusted = {}  # server id -> ids of trusted members


def has_access(guild_id, user_id):
    """Owners everywhere, trusted members in their own server."""
    return is_owner(user_id) or user_id in trusted.get(guild_id, set())


def is_owner(user_id):
    owners = [i.strip() for i in os.getenv("OWNER_ID", "").split(",")]
    return str(user_id) in owners


DAILY_LIMIT = 500  # most RC one person can give per day (per server)

# Filled in automatically when the bot starts
RC_EMOJI = "🪙"
MONEY_EMOJI = "💸"
TICK_EMOJI = "✅"
INVENTORY_EMOJI = "📦"
GIFT_EMOJI = "🎁"
TRADE_EMOJI = "🔁"
POLICY_EMOJI = "📜"
SALE_EMOJI = "🏷️"
# The newest emoji pictures live here, so main.py is the only file to copy
EMBEDDED_IMAGES = {
    "sale_tag.png": (
        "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"
    ),
    "stock_boxes.png": (
        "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"
    ),
    "sales_emoji.png": (
        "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"),
    "trade_emoji.png": (
        "iVBORw0KGgoAAAANSUhEUgAAAIAAAACACAMAAAD04JH5AAABgFBMVEWam2pbliNhZVfi4ddSZSigpJvJtJzd3d3b2de1zKDl5eZ3"
        "kWWb01fWp2PX2qVaKwmwsLA3VySmYg60sa69wsLhjzuEfoKXl5eJqjfjyXI9ggDEtaqOzzj//7bOxbkxIxd/gYHPdxz/qqp/AAB/"
        "foN/f/+jf2GqqlWq////AADAf0L//38AAAD09fbp6OvLyMrXlkfX1tfShzZGhga3t7hPlg6pp6iIhoaWlpX+/v7WkjzrqFbb3OHN"
        "i0TNfCtKSEjk2dhqSSVoZWdEfAuydzV4d3W4lGj//wC+vr4pKChqOQfYoVOSaDTGubXilUZwRRXj3eLxtWYbGho1MzPRx7Hd4eQA"
        "AAC2hk1UQi1YNhDq5dpVPCiDeXe2gzmlay+PdE6KaUbMxLo3aA6UWBRXV1bY2Nc7dwXQycSqeUfGvMLU09Krm47a5dSaczjtrGL9"
        "/fxpZFktVg6wpZa7vb3Cl2dvpjF0tTIqRw6qqqq8u8LL1rSHSwzXuW11VzF/f3+HWy2nI9n6AAAAgHRSTlP+//3i//vsGqL7Xf7/"
        "/v7/pv//Y/j//hf//v9d/wOm////AwL/Av8DAwH/AgD+/v7+/v///v/+/v4D//3//v/+//7+//79/gEE/v7+//7//v/+/v/9///+"
        "/v7+//z////+0P///lX/0f7/j/7///0x/f/+1/7///8E/v7//f4C/8lKc5AAABK2SURBVHjavZv5X9tIssDlE2OOwOTOzrFv39t9"
        "l6VWy0KWDxnZ2ExibOxMzDM4GBji4QhOAsxwTgj/+qvqbvkAeVfKD6lPArKMXF9VV1VXV8tS4mslnUg8ndsnZG7uMvHyqz8lIX29"
        "/vQckVGU3x8mnn5zgPRlel+RFRRZJg8TX741wMvEHFUoVeA/CHmYvvy2AF8SE4QSQsyUacAvanzrIXiZiOuplJFK6cQwTDiKp9Pf"
        "GOBh8ZdXZZOCE5Luq1cp8s0t8LD7y5uUDn4oK+VXr8r6RCL9rS3wajFFGEDxzZsyiScmviFAeiL90Ox20QKyYhSDxRSZ+Mo4+BqA"
        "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"),
    "policy_emoji.png": (
        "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"
        "RU5ErkJggg=="),
}


def emoji():
    return RC_EMOJI


# Turns a normal message into (command, user_id, amount), or None if it isn't one
def parse_text(content):
    text = content.strip()
    bal = re.fullmatch(rf"(?:{PREFIX}\s+(?:check\s+)?|check\s+)bal(?:ance)?(?:\s+<@!?(\d+)>)?", text, re.I)
    if bal:
        return ("balance", int(bal[1]) if bal[1] else None, None)

    match = re.fullmatch(rf"{PREFIX}\s+(.+)", text, re.I)
    if not match:
        return None
    rest = match[1].strip()

    # "m give @user 1rc", "m give @user 1 rc" or "m give @user 1"
    give = re.fullmatch(r"give\b(.*)", rest, re.I)
    if give:
        args = re.fullmatch(r"<@!?(\d+)>\s*(\d{1,9})\s*(?:rc)?", give[1].strip(), re.I)
        if not args or int(args[2]) < 1:
            return ("give_usage", None, None)
        return ("give", int(args[1]), int(args[2]))

    # "m infinite @user" turns it on, "m infinite @user off" turns it off
    infinite = re.fullmatch(r"infinite\b(.*)", rest, re.I)
    if infinite:
        args = re.fullmatch(r"<@!?(\d+)>(\s+off)?", infinite[1].strip(), re.I)
        if not args:
            return ("infinite_usage", None, None)
        return ("infinite_off" if args[2] else "infinite", int(args[1]), None)
    return None


async def balance_text(guild_id, user_id, name, own=True):
    rc, _, infinite = await get_wallet(guild_id, user_id)
    have = "you have" if own else "has"
    comma = "," if own else ""
    return f"{emoji()} | **{name}**{comma} {have} __**{'∞' if infinite else rc}**__ **RC**!"


async def set_text(guild_id, user_id, amount, by_id):
    old, infinite = await set_balance(guild_id, user_id, amount, by_id)
    reply = f"{emoji()} | Set <@{user_id}> from **{old} RC** to __**{amount} RC**__."
    if infinite:
        reply += f"\nThey still have infinite RC. Use `{PREFIX} infinite @user off` to stop that."
    return reply


async def infinite_text(guild_id, user_id, enabled, by_id):
    await set_infinite(guild_id, user_id, enabled, by_id)
    if enabled:
        return f"{emoji()} | <@{user_id}> now has **infinite RC**."
    rc, _, _ = await get_wallet(guild_id, user_id)
    return f"{emoji()} | <@{user_id}> no longer has infinite RC. Balance: __**{rc}**__ **RC**"


# ==================== cards for "m give"
TRANSFER_ERROR = "⚠️ Something went wrong. Check your balance before trying again."


def card(*items, color=None):
    view = discord.ui.LayoutView(timeout=None)
    view.add_item(discord.ui.Container(*items, accent_colour=color))
    return view


def text(content):
    return discord.ui.TextDisplay(content)


def notice(title, body, color=None):
    return card(text(f"### {title}\n{body}"), color=color)


# ==================== blacklist
BLACKLIST_MESSAGE = "Tch, you got blacklisted. Ask the developer for removing. good luck with that tho."


async def is_blacklisted(guild_id, user_id):
    return await blacklist.find_one({"guildId": str(guild_id), "userId": str(user_id)}) is not None


# ==================== crusher shop API
class ShopError(Exception):
    pass


def env_first(*names):
    return next((os.getenv(n, "").strip() for n in names if os.getenv(n, "").strip()), "")


def shop_url():
    url = (env_first("SHOP_API_URL", "SHOP_URL", "BASE_URL")
           or "https://discord-crusher-bot-production.up.railway.app").rstrip("/")
    return url.removesuffix("/api/shop")


def shop_token():
    return env_first("SHOP_API_TOKEN", "API_TOKEN", "SHOP_API_KEY", "API_KEY").removeprefix("Bearer ").strip()


def use_api():
    return bool(shop_url() and shop_token())


API_PER_MINUTE = 100  # the API allows 120
api_calls = deque()
api_session = None
blocked_until = 0.0


async def api_wait():
    """Stays under the rate limit and obeys Retry-After."""
    while True:
        now = time.monotonic()
        while api_calls and now - api_calls[0] >= 60:
            api_calls.popleft()
        delay = blocked_until - now
        if len(api_calls) >= API_PER_MINUTE:
            delay = max(delay, 60 - (now - api_calls[0]))
        if delay <= 0:
            api_calls.append(now)
            return
        await asyncio.sleep(delay)


async def api_request(method, path, body=None):
    """Returns (status, json). Retries are safe: a repeated orderId is not charged twice."""
    global api_session, blocked_until
    if api_session is None or api_session.closed:
        # long timeout: a sleeping Render service can take about a minute to wake
        api_session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=70))
    headers = {"Authorization": f"Bearer {shop_token()}"}
    problem_text = "no answer"
    for attempt in range(3):
        await api_wait()
        try:
            async with api_session.request(method, shop_url() + path, json=body, headers=headers) as response:
                if response.status == 429:
                    try:
                        pause = float(response.headers.get("Retry-After", 5))
                    except ValueError:
                        pause = 5
                    blocked_until = time.monotonic() + pause
                    problem_text = "rate limited"
                    continue
                if response.status >= 500:
                    problem_text = f"server error {response.status}"
                else:
                    try:
                        return response.status, await response.json(content_type=None)
                    except ValueError:
                        problem_text = f"status {response.status}, reply was not JSON"
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as error:
            problem_text = type(error).__name__
        await asyncio.sleep(2 * (attempt + 1))
    raise ShopError(f"Shop API {path}: {problem_text}")


async def api_balance(user_id):
    status, data = await api_request("GET", f"/api/shop/balance/{user_id}")
    if status != 200 or not data.get("ok"):
        raise ShopError(f"Balance failed: {status} {data}")
    return data["balance"]


async def api_change(kind, user_id, amount, order, reason):
    """kind is "purchase" or "refund". Returns (True, balance) or (False, balance) if too poor."""
    status, data = await api_request("POST", f"/api/shop/{kind}", {
        "userId": str(user_id), "amount": int(amount), "orderId": order, "reason": reason[:100]})
    if status == 200 and data.get("ok"):
        return True, data.get("balanceAfter")
    if status == 409 and data.get("code") == "INSUFFICIENT":
        return False, data.get("balanceAfter")
    raise ShopError(f"{kind} failed: {status} {data}")


async def undo_order(pending):
    """Returns the RC for a charge that was never delivered."""
    order, user_id, amount = pending["_id"], pending["userId"], pending["amount"]
    if not await purchases.find_one({"order": order}):
        # We may not know whether the charge went through. Sending it again with the
        # same orderId makes sure it did exactly once, so the refund is always right.
        charged, _ = await api_change("purchase", user_id, amount, order, "Confirm failed order")
        if charged:
            await api_change("refund", user_id, amount, order, "Order failed")
    await shop_orders.delete_one({"_id": order})


@tasks.loop(minutes=2)
async def settle_orders():
    old = datetime.now(timezone.utc) - timedelta(minutes=10)  # never touch one in progress
    async for pending in shop_orders.find({"at": {"$lt": old}}):
        try:
            await undo_order(pending)
        except Exception as error:
            print(f"Order {pending['_id']} still needs a refund:", error)


COOLDOWN_SECONDS = 4
last_used = {}


def cooldown(user_id):
    """Seconds this person still has to wait, or 0 (which starts a new cooldown)."""
    now = time.monotonic()
    left = last_used.get(user_id, 0) + COOLDOWN_SECONDS - now
    if left > 0:
        return int(left) + 1
    last_used[user_id] = now
    return 0


def error_text(error):
    """The usual error, plus the reason when the shop API caused it."""
    error = getattr(error, "original", error)
    return f"{ERROR}\n-# {str(error)[:300]}" if isinstance(error, ShopError) else ERROR


ready_guilds = set()  # servers where /set-up has been run


async def allowed(interaction):
    """False (after telling them) if the server isn't set up or this person is blacklisted."""
    name = interaction.command.name if interaction.command else None
    if interaction.guild_id and interaction.guild_id not in ready_guilds and name not in ("authorize", "set-up"):
        await interaction.response.send_message(
            "This server isn't set up yet. An owner must run /authorize, then /set-up.", ephemeral=True)
        return False
    if interaction.guild_id and await is_blacklisted(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message(BLACKLIST_MESSAGE, ephemeral=True)
        return False
    return True


# Every view with buttons uses this, so old buttons are blocked too
class GuardedView(discord.ui.LayoutView):
    async def interaction_check(self, interaction):
        return await allowed(interaction)


class GuardedTree(app_commands.CommandTree):
    async def interaction_check(self, interaction):
        return await allowed(interaction)


BIG_CARD_SECONDS = 5  # expired and cancelled cards delete themselves


def richie(trying, balance):
    return notice(
        f"{MONEY_EMOJI} Look At Richie Rich Over Here",
        f"You're trying to {trying}, but you only have `{balance} RC` in your wallet. "
        "Go **help** some **raids** first!\n-# Your pockets are looking dangerously empty.")


# Returns the card explaining why this can't be sent, or None if it can
def problem(balance, sent, infinite, amount):
    if infinite:
        return None
    if balance < amount:
        return richie(f"give `{amount} RC`", balance)
    if sent + amount > DAILY_LIMIT:
        return notice(
            "⛔ Daily Limit Reached",
            f"You can give `{max(0, DAILY_LIMIT - sent)} RC` more today "
            f"(limit `{DAILY_LIMIT} RC`).\n-# Resets at midnight UTC.")
    return None


class ConfirmView(GuardedView):
    def __init__(self, guild_id, sender, target, amount, balance, sent, infinite):
        super().__init__(timeout=30)
        self.guild_id, self.sender, self.target, self.amount = guild_id, sender, target, amount
        self.message = None
        self.done = False

        total = sent + amount
        percent = total * 100 // DAILY_LIMIT
        bar = ("█" * (percent // 10)).ljust(10, "░")

        owner = is_owner(sender.id)  # owners give without spending
        after = "∞" if infinite else balance if owner else balance - amount
        daily = "No limit" if infinite or owner else f"`{total} / {DAILY_LIMIT} RC` {bar} {percent}%"

        confirm = discord.ui.Button(label="Confirm", style=discord.ButtonStyle.success)
        cancel = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        confirm.callback = self.confirm
        cancel.callback = self.cancel

        self.add_item(discord.ui.Container(
            discord.ui.Section(
                text(f"## {MONEY_EMOJI} Confirm Transfer\n-# Check the details, then confirm."),
                accessory=discord.ui.Thumbnail(target.display_avatar.url)),
            discord.ui.Separator(),
            text(f"**From:** {sender.mention}\n"
                 f"**To:** {target.mention}\n"
                 f"**Amount:** `{amount} RC` {emoji()}\n"
                 f"**Your balance after:** `{after} RC`\n"
                 f"**Daily sent:** {daily}"),
            discord.ui.Separator(),
            discord.ui.ActionRow(confirm, cancel),
            text(f"-# ⏱️ Expires in 30 seconds. Only {sender.mention} can confirm."),
            accent_colour=discord.Colour.gold()))

    async def interaction_check(self, interaction):
        if not await allowed(interaction):
            return False
        if interaction.user.id != self.sender.id:
            await interaction.response.send_message("❌ This isn't your transfer.", ephemeral=True)
            return False
        return True

    # Only the first click (or the timeout) counts
    def finish(self):
        if self.done:
            return False
        self.done = True
        self.stop()
        return True

    async def confirm(self, interaction):
        if not self.finish():
            return
        try:
            await interaction.response.defer()
            new_balance = await transfer_rc(
                self.guild_id, self.sender.id, self.target.id, self.amount, DAILY_LIMIT)
            if new_balance is None:  # balance or limit changed while waiting
                wallet = await get_wallet(self.guild_id, self.sender.id)
                result = problem(*wallet, self.amount) or notice("⚠️ Transfer Failed", "Please try again.")
            else:
                result = notice(
                    f"{TICK_EMOJI} Transfer Complete",
                    f"{self.sender.mention} gave **{self.amount} RC** {emoji()} to {self.target.mention}.\n\n"
                    f"{self.sender.mention} now has `{new_balance} RC`.\n-# Transfers are final.",
                    discord.Colour.green())
            shown = await interaction.edit_original_response(view=result)
            if new_balance is None and wallet[0] >= self.amount:  # Richie Rich stays
                await shown.delete(delay=BIG_CARD_SECONDS)
        except Exception as error:
            print("Transfer failed:", error)
            await interaction.followup.send(TRANSFER_ERROR, ephemeral=True)
            return
        if new_balance is not None:
            await run_autopay(self.guild_id, self.target.id)

    async def cancel(self, interaction):
        if not self.finish():
            return
        await interaction.response.edit_message(
            view=notice("✖️ Transfer Cancelled", "No RC was moved."), delete_after=BIG_CARD_SECONDS)

    async def on_timeout(self):
        if not self.finish() or not self.message:
            return
        try:
            await self.message.edit(view=notice("⏱️ Transfer Expired", "No RC was moved."),
                                    delete_after=BIG_CARD_SECONDS)
        except discord.HTTPException as error:
            print("Couldn't expire the card:", error)


async def start_transfer(client, message, target_id, amount):
    async def say(content):
        await message.reply(content, mention_author=False)

    if target_id == message.author.id and not is_owner(message.author.id):
        return await say("❌ You can't give RC to yourself.")
    target = discord.utils.get(message.mentions, id=target_id)
    if target is None:
        try:
            target = await client.fetch_user(target_id)
        except discord.NotFound:
            return await say("❌ I couldn't find that user.")
    if target.bot:
        return await say("❌ You can't give RC to a bot.")

    balance, sent, infinite = await get_wallet(message.guild.id, message.author.id)
    refusal = problem(balance, sent, infinite or is_owner(message.author.id), amount)
    if refusal:
        stays = balance < amount  # the Richie Rich card is never deleted
        await message.reply(view=refusal, mention_author=False,
                            delete_after=None if stays else BIG_CARD_SECONDS)
        return

    view = ConfirmView(message.guild.id, message.author, target, amount, balance, sent, infinite)
    view.message = await message.reply(view=view, mention_author=False)


# ==================== channels and roles (the bot creates all of them)
LOG_CATEGORY = "Merchant Logs"
LOG_CHANNELS = {
    "purchase": "purchase-logs",
    "redeem": "redeem-logs",
    "ticket": "ticket-logs",
    "gift_trade": "gift-trade-logs",
}
TICKET_CATEGORY = "Ticket #"  # "Ticket #1", then "Ticket #2" once 50 tickets are open
VIP_ROLE = "VIP"
VIP_CATEGORY = "VIP Lounge"
MANAGER_ROLE = "Shop-manager"  # pinged in every ticket
LOG_COLOUR = discord.Colour(0x95A5A6)
setup_lock = asyncio.Lock()  # so two actions at once never create two of anything


async def hidden_from_members(guild):
    """Permissions for a private place: only the bot and the owners can see it."""
    overwrites = {
        guild.default_role: discord.PermissionOverwrite(view_channel=False),
        guild.me: discord.PermissionOverwrite(view_channel=True, send_messages=True, manage_channels=True),
    }
    for owner in os.getenv("OWNER_ID", "").split(","):
        try:
            member = await guild.fetch_member(int(owner.strip()))
            overwrites[member] = discord.PermissionOverwrite(view_channel=True, send_messages=True)
        except (ValueError, discord.HTTPException):
            pass  # that owner isn't in this server
    return overwrites


async def log_channel(guild, kind):
    """Returns the log channel, creating it (staff only) if it doesn't exist."""
    async with setup_lock:
        key = {"guildId": str(guild.id)}
        saved = await settings.find_one(key) or {}
        channel = guild.get_channel(saved.get(kind, 0))
        if channel:
            return channel

        category = discord.utils.get(guild.categories, name=LOG_CATEGORY)
        if category is None:
            category = await guild.create_category(LOG_CATEGORY, overwrites=await hidden_from_members(guild))

        channel = discord.utils.get(category.text_channels, name=LOG_CHANNELS[kind])
        if channel is None:
            channel = await category.create_text_channel(LOG_CHANNELS[kind])
        await settings.update_one(key, {"$set": {kind: channel.id}}, upsert=True)
        return channel


async def ticket_category(guild):
    """The first ticket category with room, creating it if needed."""
    async with setup_lock:
        number = 1
        while True:
            name = f"{TICKET_CATEGORY}{number}"
            category = discord.utils.find(lambda c: c.name.lower() == name.lower(), guild.categories)
            if category is None:
                return await guild.create_category(name, overwrites=await hidden_from_members(guild))
            if len(category.channels) < 50:  # Discord's limit
                return category
            number += 1


async def vip_role(guild):
    """The VIP role with its private text and voice channel, created if needed."""
    async with setup_lock:
        key = {"guildId": str(guild.id)}
        saved = await settings.find_one(key) or {}
        role = guild.get_role(saved.get("vip_role", 0))
        if role is None:
            role = discord.utils.get(guild.roles, name=VIP_ROLE) or await guild.create_role(
                name=VIP_ROLE, colour=discord.Colour.gold(), hoist=True)
            await settings.update_one(key, {"$set": {"vip_role": role.id}}, upsert=True)

        category = discord.utils.get(guild.categories, name=VIP_CATEGORY)
        if category is None:
            overwrites = await hidden_from_members(guild)
            overwrites[role] = discord.PermissionOverwrite(view_channel=True, send_messages=True, connect=True)
            category = await guild.create_category(VIP_CATEGORY, overwrites=overwrites)
        if not category.text_channels:
            await category.create_text_channel("vip-lounge")
        if not category.voice_channels:
            await category.create_voice_channel("VIP Voice")
        return role


async def manager_role(guild):
    """The Shop-manager role that handles tickets, created if needed."""
    async with setup_lock:
        key = {"guildId": str(guild.id)}
        saved = await settings.find_one(key) or {}
        role = guild.get_role(saved.get("manager_role", 0))
        if role is None:
            role = discord.utils.get(guild.roles, name=MANAGER_ROLE) or await guild.create_role(
                name=MANAGER_ROLE, colour=discord.Colour.teal(), hoist=True, mentionable=True)
            await settings.update_one(key, {"$set": {"manager_role": role.id}}, upsert=True)
        if not role.mentionable:  # otherwise the ticket ping reaches nobody
            try:
                await role.edit(mentionable=True)
            except discord.HTTPException as error:
                print(f"Couldn't make {MANAGER_ROLE} mentionable:", error)
        return role


async def staff_role(guild, name):
    """Creates a moderator role if it doesn't exist. Existing roles are left as they are."""
    async with setup_lock:
        if discord.utils.get(guild.roles, name=name) is None:
            await guild.create_role(name=name, permissions=STAFF_ROLES[name], hoist=True)


async def setup_server(guild):
    steps = [(f"{kind} log", log_channel(guild, kind)) for kind in LOG_CHANNELS]
    steps += [("ticket category", ticket_category(guild)), ("VIP lounge", vip_role(guild)),
              (f"{MANAGER_ROLE} role", manager_role(guild))]
    steps += [(f"{name} role", staff_role(guild, name)) for name in STAFF_ROLES]
    failed = []
    for label, step in steps:
        try:
            await step
        except Exception as error:
            failed.append(label)
            print(f"Couldn't create the {label} in {guild.name}:", error)
    return failed


async def next_number(guild_id, kind):
    row = await counters.find_one_and_update(
        {"_id": f"{guild_id}:{kind}"}, {"$inc": {"value": 1}},
        upsert=True, return_document=ReturnDocument.AFTER)
    return row["value"]


def stamp(moment):
    # MongoDB hands dates back without a timezone; they are UTC
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return f"<t:{int(moment.timestamp())}:F>"


def duration(start, end):
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    seconds = max(0, int((end - start).total_seconds()))
    days, seconds = divmod(seconds, 86400)
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)
    parts = [f"{n}{unit}" for n, unit in ((days, "d"), (hours, "h"), (minutes, "m")) if n]
    return " ".join(parts + [f"{seconds}s"])


def who(user):
    return f"`{user.name} (Display: {user.display_name})`"


def log_card(title, *blocks, footer):
    items = [text(f"## {title}")]
    for block in blocks:
        items += [discord.ui.Separator(), text(block)]
    items += [discord.ui.Separator(), text(f"> {footer}")]
    return card(*items, color=LOG_COLOUR)


async def log_purchase(guild, user, receipt):
    try:
        number = await next_number(guild.id, "purchase")
        view = log_card(
            f"Purchase #{number:03} Completed",
            f"**Buyer:** {user.mention}\n**Buyer Discord:** {who(user)}\n"
            f"**Item:** {receipt['item']}\n**Quantity:** {receipt['quantity']}",
            f"**Price each:** `{receipt['price']} RC`{f' ({SALE_PERCENT}% OFF)' if receipt['sale'] else ''}\n"
            f"**Total paid:** `{receipt['paid']} RC`\n"
            f"**Balance after:** `{receipt['balance']} RC`\n"
            f"**Stock left:** {receipt['left']}\n"
            f"**Purchased:** {stamp(receipt['at'])}\n**Order ID:** `{receipt['order'][:8]}`",
            f"**Purchased by:** {user.mention}",
            footer=f"{receipt['quantity']} × {receipt['item']} added to inventory")
        await (await log_channel(guild, "purchase")).send(view=view)
    except Exception as error:  # a broken log must never break a purchase
        print("Purchase log failed:", error)


async def log_redeem(guild, user, row, owned):
    try:
        number = await next_number(guild.id, "redeem")
        now = datetime.now(timezone.utc)
        remaining = owned.get(row["item"], 0)
        view = log_card(
            f"Redeem #{number:03} Requested",
            f"**User:** {user.mention}\n**User Discord:** {who(user)}\n"
            f"**Item:** {row['item']}\n**Quantity:** 1",
            f"**Bought:** {stamp(row['at'])}\n**Redeemed:** {stamp(now)}\n"
            f"**Held for:** `{duration(row['at'], now)}`\n"
            f"**Price paid:** `{row['price']} RC`\n**Order ID:** `{row['order'][:8]}`",
            f"**Redeemed by:** {user.mention}",
            footer=f"{remaining} × {row['item']} left in inventory")
        await (await log_channel(guild, "redeem")).send(view=view)
    except Exception as error:
        print("Redeem log failed:", error)


# ==================== tickets
# One layout for both the "opened" and the "deleted" log
def ticket_log(number, action, user_tag, user_id, item, order, created, channel, by, footer, extra=""):
    return log_card(
        f"Ticket #{number:03} {action}",
        f"**User:** <@{user_id}>\n**User Discord:** {user_tag or 'Not recorded'}\n"
        f"**Item:** {item}\n**Order ID:** `{order[:8]}`",
        f"**Created:** {stamp(created)}{extra}\n**Channel:** {channel}",
        by, footer=footer)


async def open_ticket(guild, member, row):
    """Creates the private channel for a redeemed item and returns it."""
    number = await next_number(guild.id, "ticket")
    category = await ticket_category(guild)
    overwrites = await hidden_from_members(guild)
    overwrites[member] = discord.PermissionOverwrite(
        view_channel=True, send_messages=True, attach_files=True, read_message_history=True)
    slug = re.sub(r"[^a-z0-9]+", "-", row["item"].lower()).strip("-")
    manager = await manager_role(guild)
    overwrites[manager] = discord.PermissionOverwrite(
        view_channel=True, send_messages=True, attach_files=True, read_message_history=True)
    channel = await category.create_text_channel(f"ticket-{number:03}-{slug}", overwrites=overwrites)
    now = datetime.now(timezone.utc)
    try:
        await tickets.insert_one({
            "guildId": str(guild.id), "channelId": channel.id, "number": number, "userId": str(member.id),
            "userTag": who(member), "channelName": channel.name,
            "item": row["item"], "order": row.get("order", ""), "createdAt": now, "open": True})
        if row["item"] in STAFF_ROLES:  # a role needs no details from the buyer
            message = f"{member.mention}, thanks for redeeming. A shop manager will give you your role."
        else:
            message = (f"{member.mention}, thanks for redeeming. Tell us the details here "
                       f"(name, colour, title, time, whatever fits your item).")
        view = discord.ui.LayoutView(timeout=None)
        view.add_item(discord.ui.Container(
            text(f"## Ticket #{number:03} · {row['item']}"),
            discord.ui.Separator(),
            text(f"{message}\n**Staff:** {manager.mention}"),
            discord.ui.Separator(),
            discord.ui.ActionRow(TicketDelete()),
            text("-# Only staff can delete this ticket, after your item is delivered."),
            accent_colour=LOG_COLOUR))
        await channel.send(view=view, allowed_mentions=discord.AllowedMentions(users=True, roles=[manager]))
    except Exception:  # never leave a half-made ticket behind
        await tickets.delete_many({"channelId": channel.id})
        await channel.delete()
        raise

    try:
        log = ticket_log(number, "Opened", who(member), str(member.id), row["item"],
                         row.get("order", ""), now, channel.mention, f"**Opened by:** {member.mention}",
                         footer="Waiting for staff")
        await (await log_channel(guild, "ticket")).send(view=log)
    except Exception as error:
        print("Ticket log failed:", error)
    return channel


async def log_ticket_delete(guild, ticket, deleted_by):
    try:
        now = datetime.now(timezone.utc)
        log = ticket_log(
            ticket["number"], "Deleted", ticket.get("userTag"), ticket["userId"], ticket["item"],
            ticket["order"], ticket["createdAt"],
            f"`{ticket.get('channelName', 'ticket-%03d' % ticket['number'])}`",
            f"**Deleted by:** {deleted_by}",
            extra=f"\n**Deleted:** {stamp(now)}\n**Duration:** `{duration(ticket['createdAt'], now)}`",
            footer=f"ticket-{ticket['number']:03} removed")
        await (await log_channel(guild, "ticket")).send(view=log)
    except Exception as error:
        print("Ticket log failed:", error)


# Marks a ticket as closed. Only one caller gets it back, so it is logged once.
async def close_ticket(channel_id):
    return await tickets.find_one_and_update({"channelId": channel_id, "open": True}, {"$set": {"open": False}})


async def is_staff(interaction):
    if has_access(interaction.guild_id, interaction.user.id) or interaction.permissions.manage_channels:
        return True
    saved = await settings.find_one({"guildId": str(interaction.guild_id)}) or {}
    return interaction.user.get_role(saved.get("manager_role", 0)) is not None


class TicketDelete(discord.ui.DynamicItem[discord.ui.Button], template=r"ticket:delete"):
    def __init__(self):
        super().__init__(discord.ui.Button(label="Delete Ticket", style=discord.ButtonStyle.danger,
                                           custom_id="ticket:delete"))

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls()

    async def interaction_check(self, interaction):
        return await allowed(interaction)

    async def callback(self, interaction):
        if not await is_staff(interaction):
            await interaction.response.send_message("Only staff can delete tickets.", ephemeral=True)
            return
        await interaction.response.send_message(view=TicketDeleteConfirm(), ephemeral=True)


class TicketDeleteConfirm(GuardedView):
    def __init__(self):
        super().__init__(timeout=60)
        yes = discord.ui.Button(label="Delete", style=discord.ButtonStyle.danger)
        yes.callback = self.confirm
        self.add_item(discord.ui.Container(
            text("### Delete this ticket?\nOnly do this once the item is delivered."),
            discord.ui.ActionRow(yes)))

    async def confirm(self, interaction):
        if not await is_staff(interaction):
            return
        await interaction.response.defer()
        ticket = await close_ticket(interaction.channel_id)
        if not ticket:
            return
        try:
            await interaction.channel.delete(reason=f"Ticket deleted by {interaction.user}")
        except discord.HTTPException as error:
            print("Couldn't delete the ticket:", error)
            await tickets.update_one({"_id": ticket["_id"]}, {"$set": {"open": True}})
            await interaction.followup.send("I couldn't delete it. Check my Manage Channels permission.",
                                            ephemeral=True)
            return
        await log_ticket_delete(interaction.guild, ticket, interaction.user.mention)


# ==================== bot and commands
load_dotenv()
ERROR = "⚠️ Something went wrong. Check the balance before trying again."


# ==================== raid coins from the crusher's MVP messages
RAID_CHANNEL = 1524379574585000006
RAID_CATEGORY = 1507282765400248340
RAID_COINS = 1  # per person per raid
RAID_TITLE = re.compile(r"raid\W*#\s*(\d+)\W*mvps", re.IGNORECASE)
MENTION = re.compile(r"<@!?(\d+)>")  # people only, not roles
raid_lock = asyncio.Lock()


def message_text(message):
    """All the text in a message: plain text, embeds and component cards."""
    parts = [message.content or ""]
    for embed in message.embeds:
        parts += [embed.author.name, embed.title, embed.description, embed.footer.text]
        for field in embed.fields:
            parts += [field.name, field.value]

    def walk(item):
        parts.append(getattr(item, "content", None))
        for child in getattr(item, "children", None) or []:
            walk(child)

    for component in message.components:
        walk(component)
    return "\n".join(part for part in parts if isinstance(part, str))


def read_raid(message):
    """(raid number, ids of the people in it), or None if this isn't an MVP message."""
    if message.channel.id != RAID_CHANNEL or not message.author.bot:
        return None  # people can't type a fake raid to get coins
    words = message_text(message)
    title = RAID_TITLE.search(words)
    if not title:
        return None
    words = re.sub(r"```.*?```", "", words, flags=re.DOTALL)  # skip the extra notes box
    return int(title.group(1)), {int(i) for i in MENTION.findall(words)}


async def give_raid_coin(guild_id, user_id, raid):
    """True if the coin was added, False if they already got it for this raid."""
    key = {"guildId": str(guild_id), "userId": str(user_id)}
    async with raid_lock:
        for _ in range(2):  # a second try in case their balance was created just now
            try:
                # one single database step: the coin and the raid number are saved together
                row = await balances.find_one_and_update(
                    {**key, "raids": {"$ne": raid}},
                    {"$inc": {"rc": RAID_COINS}, "$addToSet": {"raids": raid}},
                    upsert=True, return_document=ReturnDocument.AFTER)
            except DuplicateKeyError:
                continue
            await write_log({**key, "raid": raid}, RAID_COINS, row["rc"], "raid")
            return True
    return False


def only_pings(message):
    """A message that is nothing but mentions (long ping lists get split off the card)."""
    words = message_text(message)
    return bool(MENTION.search(words)) and not re.sub(
        r"<@[!&]?\d+>|@everyone|@here|[\W_]", "", words)


def collect_raids(messages):
    """{raid number: ids of the people in it}. Messages must be oldest first."""
    raids, waiting, last = {}, [], None  # last = the MVP message just before
    for message in messages:
        if message.channel.id != RAID_CHANNEL or not message.author.bot:
            continue
        near = lambda other: (other.author.id == message.author.id
                              and abs((message.created_at - other.created_at).total_seconds()) <= 60)
        found = read_raid(message)
        if found:
            raid, people = found
            for ping in waiting:  # pings sent just before the card
                if near(ping):
                    people |= {int(i) for i in MENTION.findall(message_text(ping))}
            raids.setdefault(raid, set()).update(people)
            waiting, last = [], (raid, message)
        elif only_pings(message):
            if last and near(last[1]):  # pings sent just after the card
                raids[last[0]] |= {int(i) for i in MENTION.findall(message_text(message))}
            else:
                waiting.append(message)
        else:
            waiting, last = [], None
    return raids


async def imported_at(guild_id):
    """If totals were ever imported, raids before that are already paid."""
    when = (await settings.find_one({"guildId": str(guild_id)}) or {}).get("imported_at")
    return when.replace(tzinfo=timezone.utc) if when else None


# ==================== raid coins from the crusher's tickets (paid the moment someone joins)
CRUSHER_ID = 1470577242676531372
TICKET_RAIDS_CATEGORY = 1570834279242530836
HELP_CONFIRMED = re.compile(r"<@!?(\d+)>\W*has confirmed for help", re.IGNORECASE)
BOOST_ITEM = "2x RC Boost"
BOOST_MINUTES = 30


async def tickets_since(guild_id):
    """When ticket rewards began here. MVP messages after this are never paid again."""
    key = {"guildId": str(guild_id)}
    await settings.update_one(
        {**key, "tickets_since": {"$exists": False}}, {"$set": {"tickets_since": datetime.now(timezone.utc)}})
    when = (await settings.find_one(key) or {}).get("tickets_since")
    return when.replace(tzinfo=timezone.utc) if when else datetime.now(timezone.utc)


async def add_boost(guild_id, user_id):
    """Each redeem adds 30 minutes on top of what is left. Returns when it ends."""
    now = datetime.now(timezone.utc)
    row = await balances.find_one_and_update(
        {"guildId": str(guild_id), "userId": str(user_id)},
        [{"$set": {
            "boostStart": {"$cond": [{"$gt": ["$boostUntil", now]}, "$boostStart", now]},
            "boostUntil": {"$add": [{"$max": ["$boostUntil", now]}, BOOST_MINUTES * 60_000]}}}],
        upsert=True, return_document=ReturnDocument.AFTER)
    return row["boostUntil"].replace(tzinfo=timezone.utc)


def coins_for(row, at):
    """2x if the boost was running when they joined."""
    start, end = row.get("boostStart"), row.get("boostUntil")
    if start and end and start.replace(tzinfo=timezone.utc) <= at < end.replace(tzinfo=timezone.utc):
        return RAID_COINS * 2
    return RAID_COINS


def joined_ids(message):
    if message.author.id != CRUSHER_ID or getattr(message.channel, "category_id", None) != TICKET_RAIDS_CATEGORY:
        return set()
    words = re.sub(r"[*_`]", "", message_text(message))
    return {int(i) for i in HELP_CONFIRMED.findall(words)}


async def give_ticket_coins(guild_id, user_id, ticket_id, at):
    """Once per person per ticket. Returns the coins added."""
    key = {"guildId": str(guild_id), "userId": str(user_id)}
    async with raid_lock:
        for _ in range(2):
            # crusher already pays the raid coin, so only the boost bonus is added here
            amount = coins_for(await balances.find_one(key) or {}, at) - RAID_COINS
            if not amount:
                return 0
            try:
                row = await balances.find_one_and_update(
                    {**key, "tickets": {"$ne": ticket_id}},
                    {"$inc": {"rc": amount}, "$addToSet": {"tickets": ticket_id}},
                    upsert=True, return_document=ReturnDocument.AFTER)
            except DuplicateKeyError:
                continue
            await write_log({**key, "ticket": ticket_id}, amount, row["rc"], "ticket")
            return amount
    return 0


async def award_ticket(message):
    guild = message.guild
    if not guild or guild.id not in ready_guilds:
        return
    people = joined_ids(message)
    if not people or message.created_at < await tickets_since(guild.id):
        return
    added = 0
    for user_id in people:
        added += await give_ticket_coins(guild.id, user_id, message.channel.id, message.created_at)
    if added:
        print(f"Gave {added} raid coins in #{message.channel.name}")
        await run_autopay(guild.id)


async def catch_up_tickets(guild):
    """Pays joins that happened while the bot was offline."""
    since = await tickets_since(guild.id)
    category = guild.get_channel(TICKET_RAIDS_CATEGORY)
    for channel in category.text_channels if category else []:
        try:
            async for message in channel.history(limit=None, after=since, oldest_first=True):
                await award_ticket(message)
        except Exception as error:
            print(f"Couldn't check #{channel.name}:", error)


class Merchant(discord.Client):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True
        intents.members = True  # needed by /spoil
        # the bot never pings anyone
        super().__init__(intents=intents, allowed_mentions=discord.AllowedMentions.none())
        self.tree = GuardedTree(self)
        self.reposted = set()

    async def setup_hook(self):
        await connect(os.environ["MONGODB_URI"])  # database before commands
        await load_restock_times()
        async for row in settings.find({"set_up": True}):
            ready_guilds.add(int(row["guildId"]))
        async for row in settings.find({"trusted": {"$exists": True}}):
            trusted[int(row["guildId"])] = {int(i) for i in row["trusted"]}
        await repair_empty_stock()
        await self.load_emojis()
        self.add_dynamic_items(StoreBuy, StoreAutopay, StorePolicy, TicketDelete)  # panel buttons keep working after a restart
        rotate_store.start()
        if use_api():
            settle_orders.start()
        print("Crusher API:", "connected to " + shop_url() if use_api() else "OFF (set SHOP_API_TOKEN)")
        midnight_restock.start()
        await self.tree.sync()

    # The emojis belong to the bot itself, so they work in every server
    async def load_emojis(self):
        for filename, data in EMBEDDED_IMAGES.items():
            try:
                Path(__file__).with_name(filename).write_bytes(base64.b64decode(data))
            except OSError as error:
                print(f"Couldn't write {filename}:", error)
        files = {  # variable name: (emoji name, image file)
            "RC_EMOJI": ("rc", "rc_emoji.png"),
            "MONEY_EMOJI": ("money_wings", "money_wings.gif"),
            "TICK_EMOJI": ("blue_tick", "blue_tick.gif"),
            "INVENTORY_EMOJI": ("stock_boxes", "stock_boxes.png"),
            "GIFT_EMOJI": ("gift_box", "gift_emoji.png"),
            "TRADE_EMOJI": ("policy_arrows", "policy_emoji.png"),  # swapped on purpose
            "POLICY_EMOJI": ("trade_board", "trade_emoji.png"),
            "SALE_EMOJI": ("sale_tag", "sale_tag.png"),
        }
        try:
            existing = await self.fetch_application_emojis()
        except Exception as error:
            print("Couldn't fetch emojis, using the defaults:", error)
            return
        for variable, (name, filename) in files.items():
            try:
                emoji = discord.utils.get(existing, name=name)
                if emoji is None:
                    image = Path(__file__).with_name(filename).read_bytes()
                    emoji = await self.create_application_emoji(name=name, image=image)
                globals()[variable] = str(emoji)
            except Exception as error:
                print(f"Emoji {name} failed, using the default:", error)

    async def on_ready(self):
        print(f"Logged in as {self.user}")
        for guild in self.guilds:
            if guild.id not in ready_guilds:
                continue
            await setup_server(guild)
            await catch_up_tickets(guild)
            if guild.id not in self.reposted:  # on_ready also runs after reconnects
                self.reposted.add(guild.id)
                await post_panel(guild, force=True)

    # If someone deletes the store panel, put it back
    async def on_raw_message_delete(self, payload):
        if await panels.find_one({"messageId": payload.message_id}) is None:
            return
        guild = self.get_guild(payload.guild_id)
        if guild and payload.channel_id == (await store_channel(guild)).id:
            await panels.delete_one({"messageId": payload.message_id})
            await post_panel(guild)

    # A ticket channel deleted by hand is still logged
    async def on_guild_channel_delete(self, channel):
        saved = await settings.find_one({"guildId": str(channel.guild.id)}) or {}
        if channel.id == saved.get("store_channel"):
            await panels.delete_many({"channelId": channel.id})
            await post_panel(channel.guild)
            return
        ticket = await close_ticket(channel.id)
        if ticket:
            await log_ticket_delete(channel.guild, ticket, "Removed by hand in Discord")

    # Text commands: "check bal", "m bal", "m give @user 1rc", "m infinite @user"
    async def forget_setup(self, guild):
        ready_guilds.discard(guild.id)
        key = {"guildId": str(guild.id)}
        await settings.update_one(key, {"$unset": {"set_up": "", "authorized": ""}})
        await panels.delete_many(key)

    async def on_guild_join(self, guild):
        await self.forget_setup(guild)

    async def on_guild_remove(self, guild):
        await self.forget_setup(guild)

    # crusher may fill in its card by editing it
    async def on_raw_message_edit(self, payload):
        channel = self.get_channel(payload.channel_id)
        if getattr(channel, "category_id", None) != TICKET_RAIDS_CATEGORY:
            return
        try:
            await award_ticket(await channel.fetch_message(payload.message_id))
        except Exception as error:
            print("Ticket edit failed:", error)

    async def on_message(self, message):
        if message.author.id == CRUSHER_ID:
            try:
                await award_ticket(message)
            except Exception as error:
                print("Ticket reward failed:", error)
        if message.author.bot or not message.guild:
            return
        if await text_command(message):
            return
        if message.guild.id not in ready_guilds:
            return
        try:
            await quest_message(message)
        except Exception as error:
            print("Quest failed:", error)
        fun = message.content.strip().lower()
        command = parse_text(message.content)
        if not command and fun not in ("!guide", "?guide", "!piro-help"):
            return
        if await is_blacklisted(message.guild.id, message.author.id):
            await message.reply(BLACKLIST_MESSAGE, mention_author=False)
            return
        if fun == "!piro-help":
            await message.reply(random.choice(PIRO_LINES), mention_author=False)
            return
        if fun in ("!guide", "?guide"):
            await message.reply(view=card(text(GUIDE)), mention_author=False)
            return
        action, target_id, amount = command

        try:
            if action == "give":
                await start_transfer(self, message, target_id, amount)
                return
            if action == "give_usage":
                reply = f"Use: `{PREFIX} give @user 1rc`"
            elif action == "balance":
                user = message.author
                if target_id and target_id != user.id:
                    user = discord.utils.get(message.mentions, id=target_id) or await self.fetch_user(target_id)
                name = discord.utils.escape_markdown(user.display_name)
                reply = await balance_text(message.guild.id, user.id, name, user.id == message.author.id)
            elif not has_access(message.guild.id, message.author.id):
                reply = "❌ Only the owner can do that."
            elif action == "infinite_usage":
                reply = f"Use: `{PREFIX} infinite @user` or `{PREFIX} infinite @user off`"
            else:
                reply = await infinite_text(
                    message.guild.id, target_id, action == "infinite", message.author.id)
        except Exception as error:
            print(error)
            reply = ERROR

        await message.reply(reply, mention_author=False)
        if action == "infinite":
            await run_autopay(message.guild.id, target_id)


client = Merchant()


# Slash commands: /balance, /set-rc
@client.tree.command(name="balance", description="Check your Raid Coin balance")
@app_commands.guild_only()
async def balance(interaction: discord.Interaction, user: discord.User = None):
    await interaction.response.defer()
    target = user or interaction.user
    name = discord.utils.escape_markdown(target.display_name)
    await interaction.followup.send(
        await balance_text(interaction.guild_id, target.id, name, target.id == interaction.user.id))


@client.tree.command(name="set-rc", description="Set someone's Raid Coins (owner only)")
@app_commands.guild_only()
async def set_rc(interaction: discord.Interaction, user: discord.User,
                 amount: app_commands.Range[int, 0, 1_000_000_000]):
    if not has_access(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)  # only you can see the reply
    await interaction.followup.send(
        await set_text(interaction.guild_id, user.id, amount, interaction.user.id),
        ephemeral=True)
    await run_autopay(interaction.guild_id, user.id)


class SpoilConfirm(discord.ui.View):
    def __init__(self, amount):
        super().__init__(timeout=300)
        self.amount, self.done = amount, False

    async def interaction_check(self, interaction):
        return has_access(interaction.guild_id, interaction.user.id) and await allowed(interaction)

    @discord.ui.button(label="Yes, give everyone", style=discord.ButtonStyle.success)
    async def confirm(self, interaction, button):
        if self.done:
            return
        self.done = True
        await interaction.response.edit_message(content="Giving coins...", view=None)
        guild = interaction.guild
        people = [m.id async for m in guild.fetch_members(limit=None) if not m.bot]
        await balances.bulk_write([
            UpdateOne({"guildId": str(guild.id), "userId": str(user_id)},
                      {"$inc": {"rc": self.amount}}, upsert=True)
            for user_id in people])
        await write_log({"guildId": str(guild.id), "userId": "everyone", "members": len(people), "ids": people},
                        self.amount, None, interaction.user.id)
        await interaction.channel.send(
            f"{emoji()} | Everyone got **{self.amount} RC**! ({len(people)} members)")
        await run_autopay(guild.id)


@client.tree.command(name="spoil", description="Give Raid Coins to everyone in the server (owner only)")
@app_commands.describe(amount="Coins for each member")
@app_commands.guild_only()
async def spoil(interaction: discord.Interaction, amount: app_commands.Range[int, 1, 100000]):
    if not has_access(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
        return
    await interaction.response.send_message(
        f"Give **{amount} RC** to every member (bots skipped)?", view=SpoilConfirm(amount), ephemeral=True)


@client.tree.command(name="authorize", description="Allow this server to use the bot (owner only)")
@app_commands.guild_only()
async def authorize(interaction: discord.Interaction):
    if not has_access(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
        return
    await settings.update_one(
        {"guildId": str(interaction.guild_id)}, {"$set": {"authorized": True}}, upsert=True)
    await interaction.response.send_message("✅ Server authorized. Now run /set-up.", ephemeral=True)


@client.tree.command(name="set-up", description="Create the bot's channels and roles (owner only)")
@app_commands.guild_only()
async def set_up(interaction: discord.Interaction):
    if not has_access(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
        return
    key = {"guildId": str(interaction.guild_id)}
    if not (await settings.find_one(key) or {}).get("authorized"):
        await interaction.response.send_message("Run /authorize first.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True, thinking=True)
    guild = interaction.guild
    failed = await setup_server(guild)
    ready_guilds.add(guild.id)
    await post_panel(guild, force=True)
    if not await panels.find_one(key):
        failed.append("store panel")
    if failed:
        ready_guilds.discard(guild.id)
        await interaction.followup.send(
            f"⚠️ Couldn't create: {', '.join(failed)}. Give me Manage Channels and Manage Roles, "
            "then run /set-up again.", ephemeral=True)
        return
    await settings.update_one(key, {"$set": {"set_up": True}})
    await tickets_since(guild.id)
    await interaction.followup.send("✅ Setup complete.", ephemeral=True)


async def add_coins(guild_id, user_id, amount, reason):
    key = {"guildId": str(guild_id), "userId": str(user_id)}
    row = await balances.find_one_and_update(
        key, {"$inc": {"rc": amount}}, upsert=True, return_document=ReturnDocument.AFTER)
    await write_log(key, amount, row["rc"], reason)


async def owner_only(interaction):
    if has_access(interaction.guild_id, interaction.user.id):
        return True
    await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
    return False


@client.tree.command(name="abuse", description="Give coins to random members and start a sale (owner only)")
@app_commands.describe(coins="Coins for each winner", winners="How many random members",
                       sale_minutes="How long prices are reduced (0 = no sale)")
@app_commands.guild_only()
async def abuse(interaction: discord.Interaction, coins: app_commands.Range[int, 1, 100000],
                winners: app_commands.Range[int, 1, 500], sale_minutes: app_commands.Range[int, 0, 1440] = 60):
    if not await owner_only(interaction):
        return
    await interaction.response.defer(ephemeral=True, thinking=True)
    guild = interaction.guild
    people = [m async for m in guild.fetch_members(limit=None) if not m.bot]
    picked = random.sample(people, min(winners, len(people)))
    given, failed = [], 0
    for member in picked:
        try:
            await add_coins(guild.id, member.id, coins, "abuse")
            given.append(member)
        except Exception as error:
            failed += 1
            print("Abuse reward failed:", error)
    report = "\n".join(f"{m.display_name} ({m.id}): {coins} RC" for m in given)
    note = f"Gave **{coins} RC** to **{len(given)}** members. Total: **{coins * len(given)} RC**."
    if failed:
        note += f" {failed} failed."
    await interaction.followup.send(
        note, file=discord.File(io.BytesIO(report.encode()), filename="winners.txt"), ephemeral=True)
    if sale_minutes:
        try:
            period = store_period(guild.id)
            until = min(max(sale_end(guild.id), int(time.time()) + sale_minutes * 60), next_reset(period))
            await save_choice(guild.id, "sale_choice", chosen_sale, {"period": period, "until": int(until)})
            await reset_store(guild)
            await interaction.followup.send(
                f"{SALE_PERCENT}% sale is on, ends <t:{int(until)}:R>.", ephemeral=True)
        except Exception as error:
            print("Abuse sale failed:", error)
            await interaction.followup.send("⚠️ The coins were given, but the sale didn't start.", ephemeral=True)
    await run_autopay(guild.id)


quests = {}  # channel id -> the quest running there (lost if the bot restarts)


def no_paste(text):
    return "\u200b".join(text)  # copy-pasting the announcement won't match


async def start_quest(interaction, channels, quest, words):
    if any(c.id in quests for c in channels):
        await interaction.response.send_message("A quest is already running there.", ephemeral=True)
        return
    for channel in channels:
        quests[channel.id] = quest
    try:
        await channels[0].send(words, allowed_mentions=discord.AllowedMentions.none())
    except discord.HTTPException:
        for channel in channels:
            quests.pop(channel.id, None)
        await interaction.response.send_message("I can't send messages there.", ephemeral=True)
        return
    await interaction.response.send_message("Quest started.", ephemeral=True)


@client.tree.command(name="quest-type", description="First to type the words wins (owner only)")
@app_commands.guild_only()
async def quest_type(interaction: discord.Interaction, reward: app_commands.Range[int, 1, 100000],
                     words: app_commands.Range[str, 1, 100], channel: discord.TextChannel):
    if await owner_only(interaction):
        quest = {"kind": "type", "answer": words.strip().casefold(), "reward": reward,
                 "host": interaction.user.id, "channels": [channel.id]}
        await start_quest(interaction, [channel], quest,
                          f"**Quest:** first to type `{no_paste(words.strip())}` wins **{reward} RC**!")


@client.tree.command(name="quest-guess", description="First to guess a number from 1 to 100 wins (owner only)")
@app_commands.guild_only()
async def quest_guess(interaction: discord.Interaction, reward: app_commands.Range[int, 1, 100000],
                      channel: discord.TextChannel):
    if await owner_only(interaction):
        quest = {"kind": "guess", "answer": random.randint(1, 100), "reward": reward,
                 "host": interaction.user.id, "channels": [channel.id]}
        await start_quest(interaction, [channel], quest,
                          f"**Quest:** guess my number from **1 to 100** to win **{reward} RC**!")


@client.tree.command(name="quest-race", description="Type the words in each channel in order (owner only)")
@app_commands.guild_only()
async def quest_race(interaction: discord.Interaction, reward: app_commands.Range[int, 1, 100000],
                     words: app_commands.Range[str, 1, 100], first: discord.TextChannel,
                     second: discord.TextChannel, third: discord.TextChannel = None):
    if not await owner_only(interaction):
        return
    channels = [c for c in (first, second, third) if c]
    if len({c.id for c in channels}) != len(channels):
        await interaction.response.send_message("Pick different channels.", ephemeral=True)
        return
    quest = {"kind": "race", "answer": words.strip().casefold(), "reward": reward,
             "host": interaction.user.id, "channels": [c.id for c in channels], "progress": {}}
    route = " → ".join(c.mention for c in channels)
    await start_quest(interaction, channels, quest,
                      f"**Race:** type `{no_paste(words.strip())}` in {route}, in that order. "
                      f"First to finish wins **{reward} RC**!")


@client.tree.command(name="quest-stop", description="Stop the quest in a channel (owner only)")
@app_commands.guild_only()
async def quest_stop(interaction: discord.Interaction, channel: discord.TextChannel):
    if await owner_only(interaction):
        quest = quests.get(channel.id)
        for channel_id in quest["channels"] if quest else []:
            quests.pop(channel_id, None)
        await interaction.response.send_message("Stopped." if quest else "No quest there.", ephemeral=True)


async def quest_message(message):
    quest = quests.get(message.channel.id)
    user = message.author
    if not quest or user.bot or user.id == quest["host"]:
        return
    typed = message.content.strip().casefold()
    if quest["kind"] == "guess":
        if not re.fullmatch(r"[0-9]{1,3}", typed):
            return
        if int(typed) != quest["answer"]:
            await message.add_reaction("⬆️" if int(typed) < quest["answer"] else "⬇️")
            return
    elif typed != quest["answer"]:
        return
    if await is_blacklisted(message.guild.id, user.id):
        return
    if quests.get(message.channel.id) is not quest:  # someone else just won
        return
    if quest["kind"] == "race":
        step = quest["progress"].get(user.id, 0)
        if message.channel.id != quest["channels"][step]:
            return
        quest["progress"][user.id] = step + 1
        if step + 1 < len(quest["channels"]):
            await message.add_reaction("✅")
            return
    for channel_id in quest["channels"]:  # close it before paying, so only one person wins
        quests.pop(channel_id, None)
    await add_coins(message.guild.id, user.id, quest["reward"], "quest")
    await message.reply(f"🏆 {user.mention} wins **{quest['reward']} RC**!")
    await run_autopay(message.guild.id)


async def undo_spoil(guild, entry_id, by_id):
    """Takes one spoil back. Returns False if it was already undone."""
    entry = await logs.find_one_and_update(
        {"_id": entry_id, "undone": {"$ne": True}}, {"$set": {"undone": True}})
    if not entry:
        return False
    people = entry.get("ids")
    if people is None:  # older spoil: everyone who was already in the server then
        at = entry["at"].replace(tzinfo=timezone.utc)
        people = [m.id async for m in guild.fetch_members(limit=None)
                  if not m.bot and m.joined_at and m.joined_at <= at]
    amount = entry["amount"]
    have = {"$ifNull": ["$rc", 0]}
    if people:
        await balances.bulk_write([
            UpdateOne({"guildId": str(guild.id), "userId": str(user_id)},
                      [{"$set": {"rc": {"$max": [0, {"$subtract": [have, amount]}]}}}])
            for user_id in people])
    await write_log({"guildId": str(guild.id), "userId": "spoil-undo", "members": len(people)},
                    -amount, None, by_id)
    return True


class SpoilUndo(discord.ui.View):
    def __init__(self, entries):
        super().__init__(timeout=300)
        self.ids = {str(e["_id"]): e["_id"] for e in entries}
        self.chosen, self.done = [], False
        self.pick.options = [discord.SelectOption(
            label=f"{e['amount']} RC to {e.get('members', '?')} members", value=str(e["_id"]),
            description=e["at"].strftime("%d %b %Y, %H:%M UTC")) for e in entries]
        self.pick.max_values = len(entries)

    async def interaction_check(self, interaction):
        return has_access(interaction.guild_id, interaction.user.id) and await allowed(interaction)

    @discord.ui.select(placeholder="Choose the spoils to remove")
    async def pick(self, interaction, select):
        self.chosen = list(select.values)
        await interaction.response.defer()

    async def run(self, interaction, keys):
        if self.done:
            return
        self.done = True
        await interaction.response.edit_message(content="Removing...", view=None)
        count = 0
        try:
            for key in keys:
                count += await undo_spoil(interaction.guild, self.ids[key], interaction.user.id)
        except Exception as error:
            print("Spoil undo failed:", error)
            await interaction.message.edit(content=f"⚠️ Something failed after {count} spoil(s). Check balances.")
            return
        await interaction.message.edit(content=f"✅ Removed {count} spoil(s).")

    @discord.ui.button(label="Remove selected", style=discord.ButtonStyle.danger)
    async def selected(self, interaction, button):
        if not self.chosen:
            await interaction.response.send_message("Choose from the list first.", ephemeral=True)
            return
        await self.run(interaction, self.chosen)

    @discord.ui.button(label="Remove all listed", style=discord.ButtonStyle.secondary)
    async def every(self, interaction, button):
        await self.run(interaction, list(self.ids))


@client.tree.command(name="good", description="Take back a /spoil (owner or trusted)")
@app_commands.guild_only()
async def good(interaction: discord.Interaction):
    if not await owner_only(interaction):
        return
    query = {"guildId": str(interaction.guild_id), "userId": "everyone", "undone": {"$ne": True}}
    entries = [e async for e in logs.find(query).sort("at", -1).limit(25)]
    if not entries:
        await interaction.response.send_message("There are no spoils to remove.", ephemeral=True)
        return
    await interaction.response.send_message(
        "Newest first. Coins already spent can't go below 0.", view=SpoilUndo(entries), ephemeral=True)


async def change_trust(interaction, user, add):
    if not is_owner(interaction.user.id):
        await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
        return
    await settings.update_one(
        {"guildId": str(interaction.guild_id)},
        {"$addToSet" if add else "$pull": {"trusted": str(user.id)}}, upsert=True)
    people = trusted.setdefault(interaction.guild_id, set())
    people.add(user.id) if add else people.discard(user.id)
    await interaction.response.send_message(
        f"<@{user.id}> is {'now' if add else 'no longer'} trusted.", ephemeral=True)


@client.tree.command(name="trust", description="Let a member use staff commands (owner only)")
@app_commands.guild_only()
async def trust(interaction: discord.Interaction, user: discord.User):
    await change_trust(interaction, user, True)


# ==================== every slash command also works as "m <command>"
PUBLIC_COMMANDS = {"ping", "balance", "inventory"}


class TextInteraction:
    """Lets a text message run a slash command."""

    def __init__(self, message, command):
        self.message, self.command, self.client = message, command, client
        self.user, self.guild, self.channel = message.author, message.guild, message.channel
        self.guild_id, self.channel_id = message.guild.id, message.channel.id
        self.permissions = message.channel.permissions_for(message.author)
        self.response = self.followup = self
        self.answered = False

    def is_done(self):
        return self.answered

    async def defer(self, **options):
        self.answered = True

    async def send(self, content=None, *, ephemeral=False, wait=False, thinking=False, **extra):
        self.answered = True
        extra.setdefault("allowed_mentions", discord.AllowedMentions.none())
        if ephemeral and "file" in extra and "view" not in extra:  # private lists go to DMs
            try:
                sent = await self.user.send(content, **extra)
                await self.message.reply("I sent it to your DMs.", mention_author=False)
                return sent
            except discord.Forbidden:
                return await self.message.reply("Open your DMs so I can send it.", mention_author=False)
        return await self.message.reply(content, mention_author=False, **extra)

    send_message = send


def text_commands():
    """{"name" or "group name": command}"""
    found = {}
    for command in client.tree.get_commands():
        if isinstance(command, app_commands.Group):
            for sub_command in command.commands:
                found[f"{command.name} {sub_command.name}"] = sub_command
        else:
            found[command.name] = command
    return found


def usage(name, command):
    parts = [f"<{p.name}>" if p.required else f"[{p.name}]" for p in command.parameters]
    return " ".join([PREFIX, name, *parts])


async def read_arguments(message, command, rest):
    """Turns the typed words into the command's options. None if something is wrong."""
    kinds = discord.AppCommandOptionType
    values, order = {}, {kinds.user: 0, kinds.channel: 1, kinds.boolean: 2, kinds.integer: 3,
                         kinds.attachment: 4, kinds.string: 5}
    patterns = {kinds.user: r"(?<!\S)(?:<@!?(\d+)>|(\d{15,20}))(?!\S)", kinds.channel: r"<#(\d+)>",
                kinds.boolean: r"(?<!\S)(true|false|everyone)(?!\S)", kinds.integer: r"(?<!\S)(\d{1,10})(?!\S)"}
    for option in sorted(command.parameters, key=lambda p: order[p.type]):
        value = None
        if option.type in patterns:
            found = re.search(patterns[option.type], rest, re.IGNORECASE)
            if found:
                raw = next(g for g in found.groups() if g)
                rest = rest[:found.start()] + rest[found.end():]
                if option.type == kinds.user:
                    value = message.guild.get_member(int(raw)) or await client.fetch_user(int(raw))
                elif option.type == kinds.channel:
                    value = message.guild.get_channel(int(raw))
                    if not isinstance(value, discord.TextChannel):
                        return None
                elif option.type == kinds.boolean:
                    value = raw.lower() != "false"
                else:
                    value = int(raw)
                    low, high = option.min_value, option.max_value
                    if (low is not None and value < low) or (high is not None and value > high):
                        return None
        elif option.type == kinds.attachment:
            value = message.attachments[0] if message.attachments else None
        elif option.name == "reply_to":
            value = str(message.reference.message_id) if message.reference else None
        else:
            value, rest = rest.strip() or None, ""
            if value and option.max_value and len(value) > option.max_value:
                return None
        if value is not None:
            values[option.name] = value
        elif option.required:
            return None
    return None if rest.strip() else values


async def text_command(message):
    """Runs "m ..." commands. True if the message was one."""
    words = message.content.split(maxsplit=2)
    if len(words) < 2 or words[0].lower() != PREFIX:
        return False
    first = words[1].lower()
    commands = text_commands()
    if first == "help":
        public = [f"`{PREFIX} bal [@user]`", f"`{PREFIX} give @user <amount>rc`", f"`{PREFIX} help`"]
        staff = [f"`{PREFIX} infinite @user [off]`"]
        for name, command in sorted(commands.items()):
            if name != "balance":
                (public if name in PUBLIC_COMMANDS else staff).append(f"`{usage(name, command)}`")
        await message.reply("**Everyone**\n" + "\n".join(public) + "\n\n**Owner or trusted**\n"
                            + "\n".join(staff) + f"\n-# `{PREFIX} trust` and `{PREFIX} remove trust` are owner only.",
                            mention_author=False)
        return True
    name, rest = first, words[2] if len(words) > 2 else ""
    if f"{first} {rest.split(maxsplit=1)[0].lower() if rest else ''}" in commands:
        parts = rest.split(maxsplit=1)
        name, rest = f"{first} {parts[0].lower()}", parts[1] if len(parts) > 1 else ""
    if name == "balance" or name not in commands:  # "m bal", "m give" and "m infinite" are read elsewhere
        return False
    command = commands[name]
    interaction = TextInteraction(message, command)
    try:
        if not await allowed(interaction):
            return True
        if name not in PUBLIC_COMMANDS and not has_access(message.guild.id, message.author.id):
            await interaction.send("❌ Only the owner or trusted members can do that.")
            return True
        values = await read_arguments(message, command, rest)
        if values is None:
            await interaction.send(f"Use: `{usage(name, command)}`")
            return True
        await command.callback(interaction, **values)
    except Exception as error:
        print(f"Text command {name} failed:", error)
        await message.reply(ERROR, mention_author=False)
    return True


@client.tree.error
async def on_tree_error(interaction, error):
    print(error)
    if interaction.response.is_done():
        await interaction.followup.send(ERROR)
    else:
        await interaction.response.send_message(ERROR, ephemeral=True)


# ==================== The Raid Store
STORE_PERIOD = 3 * 24 * 60 * 60  # the shop resets every 3 days
STORE_TZ = timezone(timedelta(hours=5, minutes=30))  # India time
# so the reset is Monday 00:00 in STORE_TZ
WEEK_OFFSET = 4 * 24 * 60 * 60 - int(STORE_TZ.utcoffset(None).total_seconds())
SALE_LENGTH = 24 * 60 * 60       # the sale lasts the whole restock day
SALE_PERCENT = 40
PANEL_LAYOUT = 9                 # raise this to redraw panels already posted
MAX_STOCK = 15                   # each item restocks with 1 to this many

# (name, price, description). The panel pictures show these prices, so change both together.
ITEMS = [
    ("VIP Access", 120, "Private lounge and voice channel."),
    ("Custom Role", 200, "Your own role with the name and colour you pick."),
    ("2x RC Boost", 60, "Double coins for 30 minutes."),
    ("Extra Backup", 170, "One extra backup request."),
    ("Date with Piro", 25, "A special date event with Piro."),
    ("Custom Title", 240, "Show off your own title."),
    ("Discount Perks", 80, "Cheaper prices in the store."),
    ("Early Updates", 220, "See new features first."),
    ("Marry Piro", 40, "Server marriage with Piro."),
    ("Prestige Items", 150, "Rare rewards for legends."),
    ("Junior Moderator", 175, "Moderator role with timeout permission."),
    ("Senior Moderator", 225, "Moderator role with timeout and message management."),
    ("Head Moderator", 275, "Moderator role with timeout and kick permissions."),
    ("Raid Manager", 250, "Role for managing raid events."),
]
# Roles the bot creates. Staff give them out from the ticket, so nobody gets powers unchecked.
STAFF_ROLES = {
    "Junior Moderator": discord.Permissions(moderate_members=True),
    "Senior Moderator": discord.Permissions(moderate_members=True, manage_messages=True),
    "Head Moderator": discord.Permissions(moderate_members=True, kick_members=True),
    "Raid Manager": discord.Permissions(manage_events=True),
}
# These are handed out by the bot at once. Every other item opens a ticket.
DIRECT_ITEMS = {"VIP Access", "Extra Backup", "2x RC Boost"}

# Which panel picture holds each item: left halves and right halves get mixed every week
LEFT = [(0, 1), (8, 2), (2, 3), (5, 4), (7, 5), (10, 6), (12, 7)]   # (item, panel number)
RIGHT = [(4, 1), (9, 2), (3, 3), (1, 4), (6, 5), (11, 6), (13, 7)]


restocked_at = {}  # guild id -> time of its last new week; its weeks count from there
# Choices made in /restock. Each lasts until that store week ends.
chosen_duo = {}    # guild id -> {"period": week, "items": [left item, right item]}
chosen_sale = {}   # guild id -> {"period": week, "until": time the sale ends, 0 for off}
MAX_QUANTITY = 99  # most of one item /restock can put in stock


async def load_restock_times():
    async for row in settings.find({"restocked_at": {"$exists": True}}):
        restocked_at[row["guildId"]] = row["restocked_at"]
    for field, cache in (("duo", chosen_duo), ("sale_choice", chosen_sale)):
        async for row in settings.find({field: {"$exists": True}}):
            cache[row["guildId"]] = row[field]


def store_period(guild_id):
    """An id for this server's current store week."""
    anchor = restocked_at.get(str(guild_id))
    if anchor is None:  # never restocked by hand: Monday to Monday
        return (int(time.time()) - WEEK_OFFSET) // STORE_PERIOD
    return anchor + (int(time.time()) - anchor) // STORE_PERIOD * STORE_PERIOD


def week_start(period):
    # small ids count Monday weeks, big ids are the start time itself
    return period if period > 10**8 else period * STORE_PERIOD + WEEK_OFFSET


def next_reset(period):
    return week_start(period) + STORE_PERIOD


def week_number(period):
    return (week_start(period) - WEEK_OFFSET) // STORE_PERIOD


def build_schedule():
    """All 91 pairs of the 14 items, one a week. Items change partners and sides,
    and nothing shows two weeks in a row."""
    everything = LEFT + RIGHT
    others, schedule = list(range(13)), []
    for turn in range(13):  # round robin: each round pairs every item once
        ring = [13] + others[turn:] + others[:turn]
        pairs = [(ring[i], ring[13 - i]) for i in range(7)]
        before = set(schedule[-1]) if schedule else set()
        after = set(schedule[0]) if turn == 12 else set()  # the list loops round
        for shift in range(7):
            order = pairs[shift:] + pairs[:shift]
            if not before & set(order[0]) and not after & set(order[-1]):
                break
        schedule += order
    return [(everything[a], everything[b]) if n % 2 else (everything[b], everything[a])
            for n, (a, b) in enumerate(schedule)]


SCHEDULE = build_schedule()


def matchup(week):
    return SCHEDULE[week % len(SCHEDULE)]


def sale_end(guild_id):
    """When this week's sale ends (or ended). 0 if it was switched off."""
    period = store_period(guild_id)
    choice = chosen_sale.get(str(guild_id))
    if choice and choice["period"] == period:
        return choice["until"]
    return week_start(period) + SALE_LENGTH


def is_sale(guild_id):
    return time.time() < sale_end(guild_id)


def price_of(index, sale):
    price = ITEMS[index][1]
    return (price * (100 - SALE_PERCENT) + 50) // 100 if sale else price


# Stock is shared by the whole server. Each item is rolled once per week.
async def get_stock(guild_id, period):
    """Returns {item index: amount left}."""
    key = {"guildId": str(guild_id), "period": period}
    left = {row["item"]: row["left"] async for row in stock.find(key)}
    if len(left) < len(ITEMS):
        for i in range(len(ITEMS)):
            if i not in left:
                try:  # $setOnInsert: never re-rolls an item that already has stock
                    await stock.update_one({**key, "item": i},
                                           {"$setOnInsert": {"left": random.randint(1, MAX_STOCK)}},
                                           upsert=True)
                except DuplicateKeyError:
                    pass
        left = {row["item"]: row["left"] async for row in stock.find(key)}
    return left


# Older versions could restock an item with 0. Removes this week's zeros that nobody
# bought, so they are rolled again. Items that really sold out stay sold out.
async def repair_empty_stock():
    async for row in stock.find({"left": 0}):
        period = store_period(row["guildId"])
        if row["period"] != period or row.get("manual"):
            continue
        start = datetime.fromtimestamp(week_start(period), timezone.utc)
        sold = await purchases.find_one(
            {"guildId": row["guildId"], "item": ITEMS[row["item"]][0], "at": {"$gte": start}})
        if not sold:
            await stock.delete_one({"_id": row["_id"]})


def stock_label(amount):
    return f"{amount} left" if amount else "Sold out"


def draw_price(draw, folder, x, y, old, new, size):
    """Covers the printed price with: old price crossed out, then the sale price."""
    small = ImageFont.truetype(str(folder / "font_bold.ttf"), size - 11)
    big = ImageFont.truetype(str(folder / "font_extrabold.ttf"), size)
    old_text, new_text = str(old), f"{new} RC"
    old_width = draw.textlength(old_text, font=small)
    gap = 10
    start = x - (old_width + gap + draw.textlength(new_text, font=big)) / 2
    draw.text((start, y + 2), old_text, font=small, fill=(130, 105, 75), anchor="lm")
    draw.line((start - 3, y + 2, start + old_width + 3, y + 2), fill=(139, 44, 30), width=3)
    draw.text((start + old_width + gap, y), new_text, font=big, fill=(139, 44, 30), anchor="lm")


def side_picture(folder, pick, side):
    """The panel with this item on the wanted side (0 is left, 1 is right)."""
    item, panel = pick
    image = Image.open(folder / f"panel_{panel}.png").convert("RGB")
    native = 0 if pick in LEFT else 1
    if native == side:
        return image
    # Both halves have the same card shapes, so paste just inside their outlines.
    result = image.copy()
    for box, radius, shift in (((42, 142, 450, 760), 28, 1110),      # art card
                               ((476, 236, 714, 664), 28, 412),      # info card
                               ((536, 214, 654, 256), 21, 412)):     # its INFO tab
        x1, y1, x2, y2 = box
        here = box if side == 0 else (x1 + shift, y1, x2 + shift, y2)
        there = (x1 + shift, y1, x2 + shift, y2) if side == 0 else box
        mask = Image.new("L", (x2 - x1, y2 - y1))
        ImageDraw.Draw(mask).rounded_rectangle((0, 0, x2 - x1 - 1, y2 - y1 - 1), radius, fill=255)
        result.paste(image.crop(there), here[:2], mask)
    return result


REPRICED = {"Junior Moderator", "Senior Moderator", "Head Moderator"}


def draw_panel(picks, amounts, sale=False):
    """Builds the panel for two items and writes the quantities. Returns PNG bytes."""
    folder = Path(__file__).parent
    first, second = picks
    left_item, right_item = first[0], second[0]
    image = side_picture(folder, first, 0)
    other = side_picture(folder, second, 1)
    half = image.width // 2
    image.paste(other.crop((half, 0, image.width, image.height)), (half, 0))
    draw = ImageDraw.Draw(image)

    label = ImageFont.truetype(str(folder / "font_bold.ttf"), 17)
    value = ImageFont.truetype(str(folder / "font_extrabold.ttf"), 31)

    for x, amount in zip((591, 1008), amounts):  # left card, right card
        draw.text((x, 384), "QUANTITY", font=label, fill=(108, 80, 48), anchor="mm")
        draw.text((x, 420), stock_label(amount), font=value,
                  fill=(56, 36, 18) if amount else (139, 44, 30), anchor="mm")

    if not sale:  # the art still shows the old moderator prices, so draw over them
        for item, info_x, art_x in ((left_item, 593, 245), (right_item, 1006, 1354)):
            if ITEMS[item][0] not in REPRICED:
                continue
            for x, y, width, size in ((info_x, 331, 105, 31), (art_x, 716, 150, 40)):
                draw.rectangle((x - width, y - 22, x + width, y + 22), fill=image.getpixel((x - width - 4, y)))
                draw.text((x, y), f"{ITEMS[item][1]} RC", fill=(139, 44, 30), anchor="mm",
                          font=ImageFont.truetype(str(folder / "font_extrabold.ttf"), size))
    if sale:
        # (item, x of info card price, x of big price under the art)
        for item, info_x, art_x in ((left_item, 593, 245), (right_item, 1006, 1354)):
            old, new = price_of(item, False), price_of(item, True)
            for x, y, width, size in ((info_x, 331, 105, 31), (art_x, 716, 150, 40)):
                draw.rectangle((x - width, y - 22, x + width, y + 22),
                               fill=image.getpixel((x - width - 4, y)))
                draw_price(draw, folder, x, y, old, new, size)
        badge = ImageFont.truetype(str(folder / "font_extrabold.ttf"), 34)
        for x, words in ((260, f"{SALE_PERCENT}% OFF"), (1340, "TODAY ONLY")):
            draw.rounded_rectangle((x - 140, 42, x + 140, 108), radius=33,
                                   fill=(139, 44, 30), outline=(243, 212, 140), width=4)
            draw.text((x, 75), words, font=badge, fill=(255, 236, 190), anchor="mm")
    buffer = io.BytesIO()
    image.save(buffer, "PNG")
    buffer.seek(0)
    return buffer


async def duo_shift(guild_id):
    """How many duos /restock has skipped ahead in this server."""
    row = await counters.find_one({"_id": f"{guild_id}:shift"})
    return row["value"] if row else 0


async def featured_picks(guild_id, period):
    """The two (item, panel number) picks on display: chosen in /restock, or the weekly rotation."""
    choice = chosen_duo.get(str(guild_id))
    if choice and choice["period"] == period:
        art = {pick[0]: pick for pick in LEFT + RIGHT}
        return [art[i] for i in choice["items"]]
    return list(matchup(week_number(period) + await duo_shift(guild_id)))


async def store_panel(guild_id, period, sale):
    """Returns (view, files) for the store message."""
    picks = await featured_picks(guild_id, period)
    featured = [item for item, _ in picks]
    left = await get_stock(guild_id, period)
    view = discord.ui.LayoutView(timeout=None)
    items, files = [], []

    def picture(source, filename):
        files.append(discord.File(source, filename=filename))
        gallery = discord.ui.MediaGallery()
        gallery.add_item(media=f"attachment://{filename}")
        return gallery

    gif = Path(__file__).with_name("store.gif")
    if gif.is_file():
        items.append(picture(gif, "store.gif"))
    image = await asyncio.to_thread(draw_panel, picks, [left[i] for i in featured], sale)
    items.append(picture(image, "panel.png"))
    if gif.is_file():  # same gif again, under the picture
        items.append(picture(gif, "store_bottom.gif"))
    if sale:
        ends = sale_end(guild_id)
        items.append(discord.ui.Separator())
        items.append(discord.ui.TextDisplay(
            f"## {SALE_EMOJI} {SALE_PERCENT}% OFF — Restock Day!\n-# Sale ends <t:{ends}:R>"))
    for i in featured:  # name and price, then Buy and Autopay
        name, price, _ = ITEMS[i]
        shown = f"~~{price}~~ `{price_of(i, True)} RC`" if sale else f"`{price} RC`"
        items.append(discord.ui.Separator())
        items.append(discord.ui.TextDisplay(f"**{name}**\n{shown} · {stock_label(left[i])}"))
        items.append(discord.ui.ActionRow(StoreBuy(i, period), StoreAutopay(i)))
    items.append(discord.ui.Separator())
    reset = next_reset(period)
    items.append(discord.ui.TextDisplay(f"### Restocks <t:{reset}:R>\n-# <t:{reset}:F>"))
    items.append(discord.ui.ActionRow(StorePolicy()))
    view.add_item(discord.ui.Container(*items))
    return view, files


panel_lock = asyncio.Lock()  # one update at a time, so old stock never overwrites new


async def refresh_panels(guild_id=None, skip_channel=None):
    """Redraws panels: one server's after a purchase, or any from an older week."""
    async with panel_lock:
        async for panel in panels.find({}):
            try:
                server = panel.get("guildId")
                if server is None:  # panels posted before this update
                    channel = await client.fetch_channel(panel["channelId"])
                    server = str(channel.guild.id)
                    await panels.update_one({"_id": panel["_id"]}, {"$set": {"guildId": server}})
                if guild_id and server != str(guild_id):
                    continue
                if panel["channelId"] == skip_channel:
                    continue
                period, sale = store_period(server), is_sale(server)
                if not guild_id and (panel.get("period"), panel.get("sale"), panel.get("layout")) == (
                        period, sale, PANEL_LAYOUT):
                    continue  # already up to date
                view, files = await store_panel(server, period, sale)
                message = client.get_partial_messageable(panel["channelId"]).get_partial_message(panel["messageId"])
                await message.edit(view=view, attachments=files)
                await panels.update_one({"_id": panel["_id"]}, {"$set": {"period": period, "sale": sale, "layout": PANEL_LAYOUT}})
            except discord.NotFound:
                await panels.delete_one({"_id": panel["_id"]})  # the panel was deleted
            except Exception as error:
                print("Couldn't update a store panel:", error)


POLICY = """## 📜 Policy and Terms
### Buying
- All purchases are final. No refunds or exchanges.
- Check the item and quantity before you confirm.
- Stock is limited, shared by the server and restocked every 3 days.
### Autopay
- Buys **1** of the item as soon as you can afford it and it is in stock.
- You never pay more than the full price shown when you turn it on.
- You can turn it off in `/inventory` any time before it buys.
### Redeeming
- **VIP Access** and **Extra Backup** are delivered instantly.
- Every other item opens a private ticket with the team.
- Redeeming is final.
### Fair play
- Raid Coins and items have no real-money value.
- Anything gained through bugs or abuse may be removed.
- Prices, items and these terms may change."""


def sold_out(name, period):
    return notice("Sold Out", f"**{name}** is sold out.\n-# Restocks <t:{next_reset(period)}:R>.")


class QuantityModal(discord.ui.Modal):
    def __init__(self, index, period):
        super().__init__(title=f"Buy {ITEMS[index][0]}", timeout=120)
        self.index, self.period = index, period
        self.quantity = discord.ui.TextInput(label="Quantity", placeholder="Enter a number", default="1", max_length=2)
        self.add_item(self.quantity)

    async def interaction_check(self, interaction):
        return await allowed(interaction)

    async def on_submit(self, interaction):
        await interaction.response.defer(ephemeral=True, thinking=True)
        await offer(interaction, self.index, self.period, self.quantity.value.strip())

    async def on_error(self, interaction, error):
        print("Quantity box failed:", error)
        await interaction.followup.send(ERROR, ephemeral=True)


async def offer(interaction, index, period, typed):
    """Private confirm card before any RC is taken."""
    async def say(content):
        await interaction.followup.send(content, ephemeral=True)

    name, _, description = ITEMS[index]
    price = price_of(index, is_sale(interaction.guild_id))
    if period != store_period(interaction.guild_id):
        return await say("The shop just reset. Try again in a minute.")
    if not re.fullmatch(r"[0-9]+", typed) or int(typed) < 1:
        return await say("Enter a whole number, 1 or more.")
    quantity = int(typed)
    left = (await get_stock(interaction.guild_id, period))[index]
    rc, _, infinite = await get_wallet(interaction.guild_id, interaction.user.id)
    total = price * quantity
    if left < 1:
        view = sold_out(name, period)
    elif quantity > left:
        view = notice("Not Enough Stock", f"Only `{left}` of **{name}** left.")
    elif not infinite and rc < total:
        view = richie(f"buy {quantity} × **{name}** for `{total} RC`", rc)
    else:
        view = BuyConfirm(interaction.user.id, index, period, quantity, "∞" if infinite else rc, left, price)
    await interaction.followup.send(view=view, ephemeral=True)


async def purchase(guild_id, user_id, index, quantity, period, price):
    """Returns (status, receipt). Status is "ok", "expired", "price", "stock" or "poor"."""
    if period != store_period(guild_id):
        return "expired", None
    if price != price_of(index, is_sale(guild_id)):  # the sale ended while they were deciding
        return "price", None
    name = ITEMS[index][0]
    sale = price != ITEMS[index][1]
    total = price * quantity
    key = {"guildId": str(guild_id), "userId": str(user_id)}
    item = {"guildId": str(guild_id), "period": period, "item": index}

    # Check and take in one step, so spam-clicking can't get extra
    after = await stock.find_one_and_update(
        {**item, "left": {"$gte": quantity}}, {"$inc": {"left": -quantity}},
        return_document=ReturnDocument.AFTER)
    if after is None:
        return "stock", None

    order, at = uuid.uuid4().hex, datetime.now(timezone.utc)
    infinite = (await balances.find_one(key) or {}).get("infinite", False)
    local, remote, pending = 0, 0, None
    try:
        if not infinite:
            have = {"$max": [{"$ifNull": ["$rc", 0]}, 0]}
            row = await balances.find_one_and_update(
                key, [{"$set": {"taken": {"$min": [have, total]}}},
                      {"$set": {"rc": {"$subtract": [{"$ifNull": ["$rc", 0]}, "$taken"]}}}],
                upsert=True, return_document=ReturnDocument.AFTER)
            local = row["taken"]
            remote = total - local
        if remote:
            charged = False
            if use_api():
                pending = {"_id": order, "userId": str(user_id), "amount": remote, "at": at}
                await shop_orders.insert_one(pending)
                charged, _ = await api_change("purchase", user_id, remote, order, f"{quantity} x {name}")
            if not charged:
                if pending:
                    await shop_orders.delete_one({"_id": order})
                await balances.update_one(key, {"$inc": {"rc": local}})
                await stock.update_one(item, {"$inc": {"left": quantity}})
                return "poor", None
        # one record per unit, so each can be redeemed on its own
        await purchases.insert_many([
            {**key, "item": name, "price": 0 if infinite else price, "order": order,
             "redeemed": False, "at": at} for _ in range(quantity)])
    except Exception:  # undo whatever was already taken
        await purchases.delete_many({"order": order})
        if local:
            await balances.update_one(key, {"$inc": {"rc": local}})
        await stock.update_one(item, {"$inc": {"left": quantity}})
        if pending:
            try:
                await undo_order(pending)
            except Exception as error:  # settle_orders tries again later
                print(f"Order {order} still needs a refund:", error)
        raise
    paid = 0 if infinite else total
    balance = "∞"
    try:
        if pending:
            await shop_orders.delete_one({"_id": order})
        if not infinite:
            balance = (await get_wallet(guild_id, user_id))[0]
    except Exception as error:  # the purchase itself is done
        print("After purchase:", error)
        balance = "?"
    await write_log({**key, "item": name, "quantity": quantity}, -paid, balance, user_id)
    return "ok", {"item": name, "quantity": quantity, "price": price, "paid": paid, "sale": sale,
                  "balance": balance, "left": after["left"], "order": order, "at": at}


# Items bought and not redeemed yet
async def get_inventory(guild_id, user_id):
    """Returns {item name: quantity}."""
    owned = {}
    async for row in purchases.find({"guildId": str(guild_id), "userId": str(user_id), "redeemed": {"$ne": True}}):
        owned[row["item"]] = owned.get(row["item"], 0) + 1
    return owned


async def redeem(guild_id, user_id, name):
    """Uses up one of an item. Returns its purchase record, or None if they have none."""
    return await purchases.find_one_and_update(
        {"guildId": str(guild_id), "userId": str(user_id), "item": name, "redeemed": {"$ne": True}},
        {"$set": {"redeemed": True, "redeemedAt": datetime.now(timezone.utc)}})


async def extra_backups(guild_id, user_id):
    row = await balances.find_one({"guildId": str(guild_id), "userId": str(user_id)}) or {}
    return row.get("extraBackups", 0)


# The inventory picture, in the same parchment style as the store
def item_art(name):
    """Cuts an item's picture out of its store panel. None if it has none."""
    index = next((i for i, item in enumerate(ITEMS) if item[0] == name), None)
    for pairs, box in ((LEFT, (56, 156, 434, 526)), (RIGHT, (1166, 156, 1544, 526))):
        for item, panel in pairs:
            if item == index:
                with Image.open(Path(__file__).with_name(f"panel_{panel}.png")) as image:
                    return image.convert("RGB").crop(box)
    return None


def draw_inventory(owned, names, selected):
    cream, paper, red = (225, 201, 152), (245, 228, 190), (139, 44, 30)
    brown, edge = (56, 36, 18), (122, 83, 46)
    image = Image.new("RGB", (1000, 724), cream)
    draw = ImageDraw.Draw(image)
    draw.rounded_rectangle((14, 14, 986, 710), 28, outline=edge, width=4)
    fit_text(draw, (500, 66), "YOUR SATCHEL", 48, 900, red)
    fit_text(draw, (500, 112), "Spoils of every raid", 22, 900, edge, "font_bold.ttf")

    if not names:
        draw.rounded_rectangle((40, 150, 960, 682), 24, fill=paper, outline=edge, width=4)
        fit_text(draw, (500, 390), "Nothing here yet", 48, 800, brown)
        fit_text(draw, (500, 450), "Buy something from the store.", 28, 800, edge, "font_bold.ttf")
    else:
        # the chosen item, large
        draw.rounded_rectangle((40, 150, 430, 682), 24, fill=paper, outline=edge, width=4)
        art = item_art(selected)
        if art:
            image.paste(art.resize((350, 343), Image.LANCZOS), (60, 170))
        about = next((item[2] for item in ITEMS if item[0] == selected), "No longer sold.")
        fit_text(draw, (235, 552), selected, 40, 350, brown)
        small = ImageFont.truetype(str(Path(__file__).with_name("font_bold.ttf")), 19)
        lines = [""]
        for word in about.split():  # wrap onto a second line when needed
            joined = f"{lines[-1]} {word}".strip()
            if lines[-1] and draw.textlength(joined, font=small) > 340:
                lines.append(word)
            else:
                lines[-1] = joined
        for n, words in enumerate(lines[:2]):
            draw.text((235, 590 + n * 24), words, font=small, fill=edge, anchor="mm")
        draw.line((110, 634, 360, 634), fill=edge, width=2)
        fit_text(draw, (235, 660), f"\u00d7 {owned[selected]} owned", 32, 350, red)

        # four rows, always including the chosen one
        start = names.index(selected) // 4 * 4
        for row, name in enumerate(names[start:start + 4]):
            y = 150 + row * 136
            chosen = name == selected
            draw.rounded_rectangle((454, y, 960, y + 124), 18, fill=paper,
                                   outline=red if chosen else edge, width=5 if chosen else 2)
            fit_text(draw, (484, y + 44), name, 32, 360, brown, anchor="lm")
            how = "Delivered instantly" if name in DIRECT_ITEMS else "Opens a ticket"
            fit_text(draw, (484, y + 90), how, 20, 360, edge, "font_bold.ttf", "lm")
            draw.ellipse((862, y + 24, 938, y + 100), fill=paper, outline=red, width=4)
            fit_text(draw, (900, y + 62), f"\u00d7{owned[name]}", 28, 64, red)

    output = io.BytesIO()
    image.save(output, "PNG")
    return output.getvalue()


class InventoryView(GuardedView):
    """Your satchel: pick an item, then use, gift or trade it."""

    def __init__(self, user_id, owned, waiting, backups, selected=None):
        super().__init__(timeout=180)
        self.user_id, self.owned, self.waiting, self.backups = user_id, owned, waiting, backups
        self.names = sorted(owned, key=lambda n: (n not in DIRECT_ITEMS, n))
        self.selected = selected if selected in owned else next(iter(self.names), None)

        parts = [text(f"## {INVENTORY_EMOJI} Your Inventory"),
                 discord.ui.MediaGallery(discord.MediaGalleryItem("attachment://satchel.png"))]
        if backups:
            parts.append(text(f"**Extra backup requests ready:** {backups}"))

        name = self.selected
        if name:
            self.choice = discord.ui.Select(placeholder="Choose an item", options=[
                discord.SelectOption(label=n, description=f"You own {owned[n]}", default=n == name)
                for n in self.names[:25]])
            self.choice.callback = self.choose
            direct = name in DIRECT_ITEMS
            use = discord.ui.Button(
                label="Redeem" if direct else "Open Ticket",
                style=discord.ButtonStyle.success if direct else discord.ButtonStyle.primary,
                disabled=name not in [item[0] for item in ITEMS])
            use.callback = self.picker(name)
            buttons = [use]
            if name not in NO_TRANSFER:
                for label, view, icon in (("Gift", GiftView, GIFT_EMOJI), ("Trade", TradeView, TRADE_EMOJI)):
                    button = discord.ui.Button(label=label, style=discord.ButtonStyle.secondary, emoji=icon)
                    button.callback = self.opener(view, name)
                    buttons.append(button)
            parts += [line(), discord.ui.ActionRow(self.choice), discord.ui.ActionRow(*buttons)]

        if waiting:
            lines = "\n".join(f"**{ITEMS[i][0]}** · `{ITEMS[i][1]} RC`" for i in waiting)
            self.menu = discord.ui.Select(
                placeholder="Turn off an autopay...",
                options=[discord.SelectOption(label=ITEMS[i][0], value=str(i)) for i in waiting])
            self.menu.callback = self.stop_autopay
            parts += [line(), text(f"**⏳ Waiting for autopay**\n{lines}"),
                      discord.ui.ActionRow(self.menu)]
        self.add_item(luxe(*parts, colour=discord.Colour.from_rgb(139, 44, 30)))

    async def file(self):
        data = await asyncio.to_thread(draw_inventory, self.owned, self.names, self.selected)
        return discord.File(io.BytesIO(data), filename="satchel.png")

    async def choose(self, interaction):
        picked = self.choice.values[0]
        await interaction.response.defer()
        owned = await get_inventory(interaction.guild_id, self.user_id)  # may have changed
        view = InventoryView(self.user_id, owned, self.waiting, self.backups, picked)
        self.stop()
        await interaction.edit_original_response(view=view, attachments=[await view.file()])

    def opener(self, view, name):
        async def open_view(interaction):
            if view is not GiftView:
                await interaction.response.send_message(view=view(self.user_id, name), ephemeral=True)
                return
            owned = await get_inventory(interaction.guild_id, self.user_id)
            if name not in owned:
                await interaction.response.send_message(f"You have no **{name}** left.", ephemeral=True)
                return
            await interaction.response.send_message(
                view=GiftView(self.user_id, name, owned[name]), file=gift_box_file(), ephemeral=True)
        return open_view

    async def interaction_check(self, interaction):
        return await allowed(interaction) and interaction.user.id == self.user_id

    def picker(self, name):
        async def pick(interaction):
            await interaction.response.send_message(view=RedeemConfirm(self.user_id, name), ephemeral=True)
        return pick

    async def stop_autopay(self, interaction):
        index = int(self.menu.values[0])
        await autopay.delete_one({"guildId": str(interaction.guild_id), "userId": str(self.user_id), "item": index})
        await interaction.response.send_message(
            view=notice("Autopay Off", f"**{ITEMS[index][0]}** will not be bought automatically."), ephemeral=True)


async def use_item(interaction, name):
    """Delivers or tickets one item. Returns the text to show."""
    guild, member = interaction.guild, interaction.user
    role = None
    if name == "VIP Access":
        role = await vip_role(guild)
        if member.get_role(role.id):
            return "You already have VIP, so your item was kept."

    used = await redeem(guild.id, member.id, name)
    if not used:
        return f"You have no **{name}** left."
    try:
        if role:
            await member.add_roles(role, reason="Redeemed VIP Access")
            result = f"You now have {role.mention}. Enjoy the VIP lounge."
        elif name == BOOST_ITEM:
            ends = await add_boost(guild.id, member.id)
            result = f"2x raid coins are on until <t:{int(ends.timestamp())}:t> (<t:{int(ends.timestamp())}:R>)."
        elif name == "Extra Backup":
            await balances.update_one({"guildId": str(guild.id), "userId": str(member.id)},
                                      {"$inc": {"extraBackups": 1}}, upsert=True)
            result = "You have 1 more backup request. `/inventory` shows how many are ready."
        else:
            channel = await open_ticket(guild, member, used)
            result = f"Your ticket is ready: {channel.mention}"
    except Exception:  # not delivered, so give the item back
        await purchases.update_one({"_id": used["_id"]}, {"$set": {"redeemed": False}})
        raise
    await log_redeem(guild, member, used, await get_inventory(guild.id, member.id))
    return result


class RedeemConfirm(GuardedView):
    def __init__(self, user_id, name):
        super().__init__(timeout=60)
        self.user_id, self.name, self.done = user_id, name, False
        label = "Redeem" if name in DIRECT_ITEMS else "Open Ticket"
        yes = discord.ui.Button(label=label, style=discord.ButtonStyle.success)
        no = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        yes.callback, no.callback = self.confirm, self.cancel
        self.add_item(discord.ui.Container(
            text(f"### Use 1 × {name}?\nThis cannot be undone."),
            discord.ui.ActionRow(yes, no)))

    async def confirm(self, interaction):
        if self.done or interaction.user.id != self.user_id:
            return
        self.done = True
        self.stop()
        await interaction.response.defer()
        try:
            result = notice("Done", await use_item(interaction, self.name))
        except Exception as error:
            print("Redeem failed:", error)
            result = notice("Redeem Failed", "Your item is safe. Please tell the server owner.")
        await interaction.edit_original_response(view=result)

    async def cancel(self, interaction):
        if self.done or interaction.user.id != self.user_id:
            return
        self.done = True
        self.stop()
        await interaction.response.edit_message(view=notice("Cancelled", "Nothing was redeemed."))


# ==================== autopay
autopay_lock = asyncio.Lock()  # so one autopay can never buy twice


async def buy_waiting(guild_id, user_id=None):
    """Buys every autopay that can be afforded now, oldest first."""
    guild = client.get_guild(int(guild_id))
    if guild is None:
        return
    query = {"guildId": str(guild_id)}
    if user_id:
        query["userId"] = str(user_id)
    orders = [order async for order in autopay.find(query).sort("at", 1)]
    bought = False
    for order in orders:
        index, buyer = order["item"], int(order["userId"])
        period, price = store_period(guild_id), price_of(order["item"], is_sale(guild_id))
        if price > order["maxPrice"]:
            continue
        rc, _, infinite = await get_wallet(guild_id, buyer)
        if (not infinite and rc < price) or (await get_stock(guild_id, period))[index] < 1:
            continue
        try:
            member = guild.get_member(buyer) or await guild.fetch_member(buyer)
        except discord.NotFound:  # they left the server
            await autopay.delete_one({"_id": order["_id"]})
            continue
        # remove the order first: a crash can lose an autopay but never charge twice
        if not (await autopay.delete_one({"_id": order["_id"]})).deleted_count:
            continue
        try:
            status, receipt = await purchase(guild_id, buyer, index, 1, period, price)
        except Exception:
            await autopay.insert_one(order)
            raise
        if status != "ok":
            await autopay.insert_one(order)
            continue
        bought = True
        await log_purchase(guild, member, receipt)
        try:
            await member.send(view=notice(
                "Autopay Complete",
                f"Bought **{receipt['item']}** for `{receipt['paid']} RC` in **{guild.name}**.\n"
                "Use `/inventory` there to redeem it."))
        except discord.HTTPException:
            pass  # their DMs are closed
    if bought:
        await reset_store(guild)


async def run_autopay(guild_id, user_id=None):
    try:
        async with autopay_lock:
            await buy_waiting(guild_id, user_id)
    except Exception as error:  # autopay must never break what triggered it
        print("Autopay failed:", error)


class AutopayConfirm(GuardedView):
    """Step 1 asks, step 2 asks again. Nothing is saved before the second yes."""

    def __init__(self, user_id, index, step=1):
        super().__init__(timeout=60)
        self.user_id, self.index, self.step, self.done = user_id, index, step, False
        name, price, _ = ITEMS[index]
        if step == 1:
            body = (f"### Autopay: {name} (1/2)\nThe bot buys **1 × {name}** for you as soon as you have "
                    f"enough RC. If you have enough now, it buys it **immediately**.\n"
                    f"**You pay at most:** `{price} RC`")
            label = "Continue"
        else:
            body = (f"### Are you sure? (2/2)\nUp to `{price} RC` will be taken **without asking again**. "
                    "Purchases are not refunded.")
            label = "Yes, turn on autopay"
        yes = discord.ui.Button(label=label, style=discord.ButtonStyle.success)
        no = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        yes.callback, no.callback = self.confirm, self.cancel
        self.add_item(discord.ui.Container(text(body), discord.ui.ActionRow(yes, no)))

    async def confirm(self, interaction):
        if self.done or interaction.user.id != self.user_id:
            return
        self.done = True
        self.stop()
        if self.step == 1:
            await interaction.response.edit_message(view=AutopayConfirm(self.user_id, self.index, step=2))
            return
        await interaction.response.defer()
        name, price, _ = ITEMS[self.index]
        key = {"guildId": str(interaction.guild_id), "userId": str(self.user_id), "item": self.index}
        try:
            await autopay.update_one(
                key, {"$set": {"maxPrice": price, "at": datetime.now(timezone.utc)}}, upsert=True)
            await run_autopay(interaction.guild_id, self.user_id)
            waiting = await autopay.find_one(key)
            rc, _, _ = await get_wallet(interaction.guild_id, self.user_id)
        except Exception as error:
            print("Autopay setup failed:", error)
            await interaction.edit_original_response(view=notice(
                "Autopay", "Something went wrong. Check `/inventory` to see if it is on."))
            return
        if not waiting:
            result = notice("Bought", f"**{name}** is in your inventory. Use `/inventory` to redeem it.")
        else:
            need = waiting["maxPrice"] if not is_sale(interaction.guild_id) else price_of(self.index, True)
            reason = (f"Earn `{need - rc} RC` more and it will be bought for you." if rc < need
                      else "It is out of stock. It will be bought after a restock.")
            result = notice("Autopay On", f"**{name}**: {reason}\n-# Turn it off in `/inventory`.")
        await interaction.edit_original_response(view=result)

    async def cancel(self, interaction):
        if self.done or interaction.user.id != self.user_id:
            return
        self.done = True
        self.stop()
        await interaction.response.edit_message(view=notice("Cancelled", "Autopay is off. No RC was taken."))


class StoreAutopay(discord.ui.DynamicItem[discord.ui.Button], template=r"store:auto:(?P<item>\d+)"):
    def __init__(self, item):
        super().__init__(discord.ui.Button(label="Autopay", style=discord.ButtonStyle.primary,
                                           custom_id=f"store:auto:{item}"))
        self.index = item

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(int(match["item"]))

    async def interaction_check(self, interaction):
        return await allowed(interaction)

    async def callback(self, interaction):
        name = ITEMS[self.index][0]
        if await autopay.find_one({"guildId": str(interaction.guild_id), "userId": str(interaction.user.id),
                                   "item": self.index}):
            await interaction.response.send_message(
                view=notice("Already On", f"Autopay for **{name}** is on. Turn it off in `/inventory`."),
                ephemeral=True)
            return
        await interaction.response.send_message(
            view=AutopayConfirm(interaction.user.id, self.index), ephemeral=True)


class BuyConfirm(GuardedView):
    def __init__(self, user_id, index, period, quantity, balance, left, price):
        super().__init__(timeout=60)
        self.user_id, self.index, self.done = user_id, index, False
        self.period, self.quantity, self.price = period, quantity, price
        name, _, description = ITEMS[index]
        yes = discord.ui.Button(label="Confirm", style=discord.ButtonStyle.success)
        no = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        yes.callback, no.callback = self.confirm, self.cancel
        self.add_item(discord.ui.Container(
            text(f"### Buy {quantity} × {name}?\n{description}\n\n**Total:** `{price * quantity} RC`\n"
                 f"**Your balance:** `{balance} RC`\n**In stock:** `{left}`\n-# No refunds."),
            discord.ui.ActionRow(yes, no)))

    async def confirm(self, interaction):
        if self.done or interaction.user.id != self.user_id:
            return
        self.done = True
        self.stop()
        await interaction.response.defer()
        name = ITEMS[self.index][0]
        try:
            status, receipt = await purchase(
                interaction.guild_id, self.user_id, self.index, self.quantity, self.period, self.price)
        except Exception as error:
            print("Purchase failed:", error)
            await interaction.edit_original_response(view=notice("Purchase Failed", "Check your balance and try again."))
            return
        if status == "poor":
            rc, _, _ = await get_wallet(interaction.guild_id, self.user_id)
            await interaction.edit_original_response(view=richie(
                f"buy {self.quantity} × **{name}** for `{self.price * self.quantity} RC`", rc))
            return
        if status != "ok":
            reason = {"expired": "The shop reset. No RC was taken.",
                      "price": "The price changed. No RC was taken, press Buy again.",
                      "stock": f"Not enough **{name}** left. No RC was taken."}[status]
            await interaction.edit_original_response(view=notice("Purchase Failed", reason))
            return
        await interaction.edit_original_response(view=notice(
            "Purchase Complete",
            f"**{self.quantity} × {name}** added to your inventory. Redeem it with `/inventory`.\n"
            f"**Balance left:** `{receipt['balance']} RC`"))
        await log_purchase(interaction.guild, interaction.user, receipt)
        try:
            await reset_store(interaction.guild)  # show the new quantity
        except Exception as error:
            print("Couldn't refresh the store:", error)

    async def cancel(self, interaction):
        if self.done or interaction.user.id != self.user_id:
            return
        self.done = True
        self.stop()
        await interaction.response.edit_message(view=notice("Cancelled", "No RC was taken."))


class StoreBuy(discord.ui.DynamicItem[discord.ui.Button], template=r"store:buy:(?P<item>\d+):(?P<period>\d+)"):
    def __init__(self, item, period):
        super().__init__(discord.ui.Button(label="Buy", style=discord.ButtonStyle.success,
                                           custom_id=f"store:buy:{item}:{period}"))
        self.index, self.period = item, period

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(int(match["item"]), int(match["period"]))

    async def interaction_check(self, interaction):
        return await allowed(interaction)

    async def callback(self, interaction):
        if self.period != store_period(interaction.guild_id):
            await interaction.response.send_message("The shop just reset. Try again in a minute.", ephemeral=True)
            return
        await interaction.response.send_modal(QuantityModal(self.index, self.period))


class StorePolicy(discord.ui.DynamicItem[discord.ui.Button], template=r"store:policy"):
    def __init__(self):
        super().__init__(discord.ui.Button(label="Policy and Terms", style=discord.ButtonStyle.secondary, emoji=POLICY_EMOJI,
                                           custom_id="store:policy"))

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls()

    async def interaction_check(self, interaction):
        return await allowed(interaction)

    async def callback(self, interaction):
        await interaction.response.send_message(view=card(text(POLICY.replace("📜", POLICY_EMOJI, 1))), ephemeral=True)


STORE_CHANNEL = "raid-store"


async def store_channel(guild):
    """The store's own channel. Members can read it, only the bot writes in it."""
    async with setup_lock:
        key = {"guildId": str(guild.id)}
        saved = await settings.find_one(key) or {}
        channel = guild.get_channel(saved.get("store_channel", 0))
        if channel is None:
            channel = discord.utils.get(guild.text_channels, name=STORE_CHANNEL)
            if channel is None:
                channel = await guild.create_text_channel(STORE_CHANNEL, overwrites={
                    guild.default_role: discord.PermissionOverwrite(view_channel=True, send_messages=False),
                    guild.me: discord.PermissionOverwrite(view_channel=True, send_messages=True, attach_files=True)})
            await settings.update_one(key, {"$set": {"store_channel": channel.id}}, upsert=True)
        return channel


async def post_panel(guild, force=False):
    """Posts a fresh panel in the store channel and removes the old one.
    Without force, only when this week's panel isn't there yet."""
    if guild.id not in ready_guilds:
        return
    try:
        channel = await store_channel(guild)
        async with panel_lock:
            period, sale = store_period(guild.id), is_sale(guild.id)
            old = [row async for row in panels.find({"channelId": channel.id})]
            if not force and any(row.get("period") == period for row in old):
                return
            view, files = await store_panel(guild.id, period, sale)
            message = await channel.send(view=view, files=files)
            await panels.insert_one({"guildId": str(guild.id), "channelId": channel.id, "messageId": message.id,
                                     "period": period, "sale": sale, "layout": PANEL_LAYOUT})
            for row in old:  # forget it first, so deleting it doesn't count as "removed by hand"
                await panels.delete_one({"_id": row["_id"]})
                try:
                    await channel.get_partial_message(row["messageId"]).delete()
                except discord.NotFound:
                    pass
    except Exception as error:
        print(f"Couldn't post the store in {guild.name}:", error)


async def reset_store(guild):
    """After a purchase: a fresh panel in the store channel, and updated /paste copies."""
    await post_panel(guild, force=True)
    await refresh_panels(guild.id, skip_channel=(await store_channel(guild)).id)


@tasks.loop(seconds=60)
async def rotate_store():
    for guild in client.guilds:  # new week, or the panel is missing
        await post_panel(guild)
    try:
        await refresh_panels()
    except Exception as error:
        print("Store rotation failed:", error)
    for guild in client.guilds:  # catches restocks, sales and anything missed
        await run_autopay(guild.id)


@rotate_store.before_loop
async def before_rotate():
    await client.wait_until_ready()


# Fires right at 00:00: new stock and sale every 3 days, sale removed a day later
@tasks.loop(time=clock(0, 0, tzinfo=STORE_TZ))
async def midnight_restock():
    await asyncio.sleep(1)  # make sure the new day has started
    for guild in client.guilds:
        await post_panel(guild)
    try:
        await refresh_panels()
    except Exception as error:
        print("Midnight restock failed:", error)


@midnight_restock.before_loop
async def before_midnight():
    await client.wait_until_ready()


@client.tree.command(name="paste", description="Post the Raid Store panel here (owner only)")
@app_commands.guild_only()
async def paste(interaction: discord.Interaction):
    if not has_access(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message("Only the owner can do that.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    try:
        period, sale = store_period(interaction.guild_id), is_sale(interaction.guild_id)
        view, files = await store_panel(interaction.guild_id, period, sale)
        message = await interaction.channel.send(view=view, files=files)
        await panels.insert_one({"guildId": str(interaction.guild_id), "channelId": message.channel.id, "messageId": message.id, "period": period,
                                 "sale": sale, "layout": PANEL_LAYOUT})
    except Exception as error:
        print("Paste failed:", error)
        await interaction.followup.send(
            "I couldn't post the store. Check the panel images and my channel permissions.", ephemeral=True)
        return
    await interaction.followup.send("Store posted.", ephemeral=True)


@client.tree.command(name="inventory", description="See and use your items")
@app_commands.guild_only()
async def inventory(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)  # only you can ever see it
    guild_id, user_id = interaction.guild_id, interaction.user.id
    owned = await get_inventory(guild_id, user_id)
    query = {"guildId": str(guild_id), "userId": str(user_id)}
    waiting = [row["item"] async for row in autopay.find(query)]
    view = InventoryView(user_id, owned, waiting, await extra_backups(guild_id, user_id))
    await interaction.followup.send(view=view, file=await view.file(), ephemeral=True)


# ==================== pictures for gifting and trading
TRADE_SECONDS = 60
GOLD, GREEN, RED, GREY = (245, 190, 72), (67, 200, 129), (237, 84, 90), (140, 143, 152)


def plain_name(user):
    """The display name if the picture font can draw it, else the username."""
    return user.display_name if user.display_name.isascii() else user.name


def fit_text(draw, xy, words, size, width, colour, font="font_extrabold.ttf", anchor="mm"):
    path = str(Path(__file__).with_name(font))
    face = ImageFont.truetype(path, size)
    while draw.textlength(words, font=face) > width and size > 18:
        size -= 2
        face = ImageFont.truetype(path, size)
    while draw.textlength(words, font=face) > width:
        words = words[:-4] + "..."
    draw.text(xy, words, font=face, fill=colour, anchor=anchor)


def draw_deal(left, right, colour=GOLD, stamp_text=None, one_way=False, count=1):
    """left and right are (heading, item). Returns PNG bytes."""
    image = Image.new("RGB", (1000, 360), (18, 18, 22))
    draw = ImageDraw.Draw(image)
    draw.rectangle((8, 8, 991, 351), outline=(92, 74, 38), width=2)
    for x, (heading, item) in ((36, left), (584, right)):
        draw.rounded_rectangle((x, 36, x + 380, 324), 24, fill=(30, 30, 37), outline=colour, width=3)
        draw.rounded_rectangle((x + 12, 48, x + 368, 312), 16, outline=(92, 74, 38), width=1)
        middle = x + 190
        fit_text(draw, (middle, 96), heading, 32, 330, (188, 184, 172), "font_bold.ttf")
        draw.line((x + 60, 138, x + 320, 138), fill=(130, 104, 52), width=2)
        draw.polygon([(middle, 129), (middle + 9, 138), (middle, 147), (middle - 9, 138)], fill=colour)
        fit_text(draw, (middle, 194), f"{count} \u00d7", 42, 330, colour)
        fit_text(draw, (middle, 260), item, 48, 330, (250, 246, 236))

    # the badge in the middle: the gift box for a gift, two arrows for a trade
    draw.line((500, 36, 500, 104), fill=(92, 74, 38), width=2)
    draw.line((500, 256, 500, 324), fill=(92, 74, 38), width=2)
    draw.ellipse((432, 112, 568, 248), fill=(30, 30, 37), outline=colour, width=4)
    if one_way:
        with Image.open(Path(__file__).with_name("gift_emoji.png")) as box:
            box = box.convert("RGBA").resize((96, 96), Image.LANCZOS)
        image.paste(box, (452, 132), box)
    else:
        for y, way in ((165, 1), (195, -1)):
            tip = 500 + 38 * way
            draw.line((500 - 38 * way, y, tip - 8 * way, y), fill=colour, width=8)
            draw.polygon([(tip, y), (tip - 22 * way, y - 15), (tip - 22 * way, y + 15)], fill=colour)

    if stamp_text:
        image = Image.blend(image, Image.new("RGB", image.size), 0.45)  # dim the offer
        layer = Image.new("RGBA", image.size)
        pen = ImageDraw.Draw(layer)
        face = ImageFont.truetype(str(Path(__file__).with_name("font_extrabold.ttf")), 72)
        half = pen.textlength(stamp_text, font=face) / 2 + 40
        pen.rounded_rectangle((500 - half, 120, 500 + half, 240), 20, fill=(24, 25, 30, 245),
                              outline=colour, width=8)
        pen.text((500, 180), stamp_text, font=face, fill=colour, anchor="mm")
        layer = layer.rotate(7, resample=Image.BICUBIC)
        image = Image.alpha_composite(image.convert("RGBA"), layer).convert("RGB")

    output = io.BytesIO()
    image.save(output, "PNG")
    return output.getvalue()


async def deal_file(*args, **kwargs):
    data = await asyncio.to_thread(draw_deal, *args, **kwargs)
    return discord.File(io.BytesIO(data), filename="deal.png")


def picture():
    return discord.ui.MediaGallery(discord.MediaGalleryItem("attachment://deal.png"))


async def set_stock(guild_id, items, amount, add=False):
    """Sets (or adds to) the stock of these items. None means a random amount each."""
    period = store_period(guild_id)
    await get_stock(guild_id, period)  # makes sure every row exists
    for index in items:
        key = {"guildId": str(guild_id), "period": period, "item": index}
        value = random.randint(1, MAX_STOCK) if amount is None else amount
        if add:
            value = {"$min": [MAX_QUANTITY, {"$add": ["$left", value]}]}
        await stock.update_one(key, [{"$set": {"left": value, "manual": True}}])


async def save_choice(guild_id, field, cache, value):
    await settings.update_one({"guildId": str(guild_id)}, {"$set": {field: value}}, upsert=True)
    cache[str(guild_id)] = value


async def new_week(guild_id):
    """Fresh random stock, the next duo and a 24 hour sale."""
    guild_id = str(guild_id)
    now = int(time.time())
    await settings.update_one({"guildId": guild_id}, {"$set": {"restocked_at": now}}, upsert=True)
    restocked_at[guild_id] = now
    for index in range(len(ITEMS)):
        await stock.update_one(
            {"guildId": guild_id, "period": now, "item": index},
            {"$set": {"left": random.randint(1, MAX_STOCK)}}, upsert=True)
    await next_number(guild_id, "shift")  # move on to the next duo


class StockAmount(discord.ui.Modal):
    def __init__(self, parent, add):
        super().__init__(title="Add to stock" if add else "Set the stock", timeout=300)
        self.parent, self.add = parent, add
        self.amount = discord.ui.TextInput(
            label="How many to add?" if add else "New quantity (0 = sold out)",
            placeholder=f"0 to {MAX_QUANTITY}", max_length=2)
        self.add_item(self.amount)

    async def interaction_check(self, interaction):
        return await allowed(interaction) and has_access(interaction.guild_id, interaction.user.id)

    async def on_submit(self, interaction):
        typed = self.amount.value.strip()
        if not re.fullmatch(r"[0-9]{1,2}", typed):
            await interaction.response.send_message(f"Enter a number from 0 to {MAX_QUANTITY}.", ephemeral=True)
            return
        await self.parent.change_stock(interaction, int(typed), self.add)

    async def on_error(self, interaction, error):
        print("Stock box failed:", error)
        await interaction.followup.send(ERROR, ephemeral=True)


class RestockView(GuardedView):
    """The owner's private control panel for the shop."""

    def __init__(self, guild_id, left, featured, selected=(), note="", confirm_week=False):
        super().__init__(timeout=600)
        self.guild_id, self.selected, self.featured = guild_id, list(selected), list(featured)
        self.confirm_week = confirm_week
        sale = is_sale(guild_id)
        reset = next_reset(store_period(guild_id))

        rows = "\n".join(
            f"{'▸ ' if i in self.selected else ''}**{item[0]}** · {stock_label(left[i])}"
            f"{' · on display' if i in featured else ''}"
            for i, item in enumerate(ITEMS))
        status = f"on, ends <t:{sale_end(guild_id)}:R>" if sale else "off"

        self.pick = discord.ui.Select(
            placeholder="1. Choose items to restock", min_values=1, max_values=len(ITEMS),
            options=[discord.SelectOption(label=item[0], value=str(i), default=i in self.selected,
                                          description=stock_label(left[i])) for i, item in enumerate(ITEMS)])
        self.pick.callback = self.choose
        self.duo = discord.ui.Select(
            placeholder="Change the 2 items on display", min_values=2, max_values=2,
            options=[discord.SelectOption(label=item[0], value=str(i), default=i in featured)
                     for i, item in enumerate(ITEMS)])
        self.duo.callback = self.display

        none = not self.selected
        primary, plain = discord.ButtonStyle.primary, discord.ButtonStyle.secondary
        actions = [self.button("Set quantity", self.ask_set, primary, none),
                   self.button("Add more", self.ask_add, primary, none),
                   self.button("Random", self.randomise, plain, none),
                   self.button("Sold out", self.empty, discord.ButtonStyle.danger, none),
                   self.button("Select all", self.select_all)]
        shop = [self.button("Stop sale" if sale else "Start sale", self.toggle_sale),
                self.button("Confirm new week" if confirm_week else "New week", self.week,
                            discord.ButtonStyle.danger if confirm_week else plain)]

        parts = [text(f"## {SALE_EMOJI} Restock Panel\n-# Only you can see this. Changes go live at once."),
                 discord.ui.Separator(), text(rows),
                 text(f"**Sale:** {status}\n**Next restock:** <t:{reset}:R>"),
                 discord.ui.Separator(), discord.ui.ActionRow(self.pick),
                 text("**2.** Choose what to do with them"), discord.ui.ActionRow(*actions),
                 discord.ui.Separator(), discord.ui.ActionRow(self.duo), discord.ui.ActionRow(*shop)]
        if note:
            parts.append(text(note))
        self.add_item(luxe(*parts))

    def button(self, label, callback, style=discord.ButtonStyle.secondary, disabled=False):
        button = discord.ui.Button(label=label, style=style, disabled=disabled)
        button.callback = callback
        return button

    async def interaction_check(self, interaction):
        return await allowed(interaction) and has_access(interaction.guild_id, interaction.user.id)

    @classmethod
    async def build(cls, guild_id, selected=(), note="", confirm_week=False):
        period = store_period(guild_id)
        left = await get_stock(guild_id, period)
        featured = [item for item, _ in await featured_picks(guild_id, period)]
        return cls(guild_id, left, featured, selected, note, confirm_week)

    async def redraw(self, interaction, note="", confirm_week=False):
        view = await self.build(self.guild_id, self.selected, note, confirm_week)
        self.stop()
        await interaction.edit_original_response(view=view)

    async def publish(self, interaction, note):
        """Shows the change in the store, then on this panel."""
        await reset_store(interaction.guild)
        await run_autopay(self.guild_id)  # anyone waiting for stock gets theirs
        await self.redraw(interaction, note)

    async def change_stock(self, interaction, amount, add=False):
        await interaction.response.defer()
        await set_stock(self.guild_id, self.selected, amount, add)
        await self.publish(interaction, f"{TICK_EMOJI} Updated {len(self.selected)} item(s).")

    async def choose(self, interaction):
        self.selected = [int(value) for value in self.pick.values]
        await interaction.response.defer()
        await self.redraw(interaction)

    async def select_all(self, interaction):
        self.selected = list(range(len(ITEMS)))
        await interaction.response.defer()
        await self.redraw(interaction)

    async def ask_set(self, interaction):
        await interaction.response.send_modal(StockAmount(self, False))

    async def ask_add(self, interaction):
        await interaction.response.send_modal(StockAmount(self, True))

    async def randomise(self, interaction):
        await self.change_stock(interaction, None)

    async def empty(self, interaction):
        await self.change_stock(interaction, 0)

    async def display(self, interaction):
        items = [int(value) for value in self.duo.values]
        await interaction.response.defer()
        await save_choice(self.guild_id, "duo", chosen_duo,
                          {"period": store_period(self.guild_id), "items": items})
        await self.publish(interaction, f"{TICK_EMOJI} Now showing **{ITEMS[items[0]][0]}** and "
                                        f"**{ITEMS[items[1]][0]}**.")

    async def toggle_sale(self, interaction):
        await interaction.response.defer()
        period = store_period(self.guild_id)
        until = 0 if is_sale(self.guild_id) else min(int(time.time()) + SALE_LENGTH, next_reset(period))
        await save_choice(self.guild_id, "sale_choice", chosen_sale, {"period": period, "until": until})
        await self.publish(interaction, f"{TICK_EMOJI} Sale {'started' if until else 'stopped'}.")

    async def week(self, interaction):
        await interaction.response.defer()
        if not self.confirm_week:
            await self.redraw(interaction, "New week replaces **all** stock with random amounts, "
                                           "moves to the next duo and starts a sale.", True)
            return
        await new_week(self.guild_id)
        await self.publish(interaction, f"{TICK_EMOJI} New week started.")


@client.tree.command(name="restock", description="Open the shop's restock panel (owner only)")
@app_commands.guild_only()
async def restock(interaction: discord.Interaction):
    if not has_access(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message("Only the owner can do that.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    try:
        view = await RestockView.build(interaction.guild_id)
    except Exception as error:
        print("Restock failed:", error)
        await interaction.followup.send("I couldn't open the restock panel. Please try again.", ephemeral=True)
        return
    await interaction.followup.send(view=view, ephemeral=True)


def line():
    """A divider with breathing room."""
    return discord.ui.Separator(spacing=discord.SeparatorSpacing.large)


def luxe(*items, colour=None):
    return discord.ui.Container(*items, accent_colour=colour or discord.Colour.from_rgb(*GOLD))


def gift_box_file():
    return discord.File(Path(__file__).with_name("gift_emoji.png"), filename="gift_emoji.png")


# ==================== gifting and trading
GIFTS_PER_DAY = 5
TRADES_PER_DAY = 3
NO_TRANSFER = set(STAFF_ROLES)  # staff powers can't be passed around


def owner_key(guild_id, user_id):
    return {"guildId": str(guild_id), "userId": str(user_id)}


async def use_limit(guild_id, user_id, kind, limit, count=1):
    """Counts gifts or trades. False if they would pass today's limit (India time)."""
    key = {**owner_key(guild_id, user_id), "day": datetime.now(STORE_TZ).date().isoformat()}
    await daily.update_one(key, {"$setOnInsert": {"gifts": 0, "trades": 0}}, upsert=True)
    return await daily.find_one_and_update(
        {**key, kind: {"$lte": limit - count}}, {"$inc": {kind: count}}) is not None


async def refund_limit(guild_id, user_id, kind, count=1):
    key = {**owner_key(guild_id, user_id), "day": datetime.now(STORE_TZ).date().isoformat()}
    await daily.update_one({**key, kind: {"$gte": count}}, {"$inc": {kind: -count}})


async def hold(guild_id, user_id, name):
    """Locks one unused item so it can't be redeemed or sent twice."""
    return await purchases.find_one_and_update(
        {**owner_key(guild_id, user_id), "item": name, "redeemed": {"$ne": True}},
        {"$set": {"redeemed": True, "held": True}})


async def release(row, new_owner=None):
    change = {"redeemed": False}
    if new_owner:
        change["userId"] = str(new_owner)
    await purchases.update_one({"_id": row["_id"]}, {"$set": change, "$unset": {"held": ""}})


async def gift(guild_id, sender_id, target_id, name, count=1):
    """Sends all of them or none. Returns "ok", "limit" or "gone"."""
    if not await use_limit(guild_id, sender_id, "gifts", GIFTS_PER_DAY, count):
        return "limit"
    held, sent = [], False
    try:
        for _ in range(count):
            row = await hold(guild_id, sender_id, name)
            if not row:
                return "gone"
            held.append(row)
        for row in held:
            await release(row, target_id)
        sent = True
        return "ok"
    finally:
        if not sent:
            for row in held:
                await release(row, sender_id)
            await refund_limit(guild_id, sender_id, "gifts", count)


async def trade(guild_id, a_id, a_item, b_id, b_item):
    """Swaps one item each. Both move or neither does."""
    counted, held = [], []
    try:
        for user_id in (a_id, b_id):
            if not await use_limit(guild_id, user_id, "trades", TRADES_PER_DAY):
                return "limit"
            counted.append(user_id)
        for user_id, name in ((a_id, a_item), (b_id, b_item)):
            row = await hold(guild_id, user_id, name)
            if not row:
                return "gone"
            held.append(row)
        await release(held[0], b_id)
        await release(held[1], a_id)
        held, counted = [], []  # done, nothing to undo
        return "ok"
    finally:
        for row in held:
            await release(row)
        for user_id in counted:
            await refund_limit(guild_id, user_id, "trades")


async def log_transfer(guild, title, body):
    try:
        log = log_card(title, body, f"**Time:** {stamp(datetime.now(timezone.utc))}", footer="Raid Store")
        await (await log_channel(guild, "gift_trade")).send(view=log)
    except Exception as error:
        print("Gift/trade log failed:", error)


async def cannot_receive(interaction, member):
    if member.bot or member.id == interaction.user.id:
        return "Pick another member, not yourself or a bot."
    if await is_blacklisted(interaction.guild_id, member.id):
        return "That member is blacklisted."
    return None


class OwnedView(GuardedView):
    """A private step that only its owner can press, and only once."""

    def __init__(self, user_id, timeout=60):
        super().__init__(timeout=timeout)
        self.user_id, self.done = user_id, False

    async def interaction_check(self, interaction):
        return await allowed(interaction) and interaction.user.id == self.user_id

    def button(self, label, callback, style=discord.ButtonStyle.secondary):
        button = discord.ui.Button(label=label, style=style)
        button.callback = callback
        return button

    async def cancel(self, interaction):
        self.done = True
        self.stop()
        await interaction.response.edit_message(view=notice("Cancelled", "Nothing was sent."))


class GiftAmount(discord.ui.Modal):
    def __init__(self, parent):
        super().__init__(title="How many to gift?", timeout=60)
        self.parent = parent
        self.amount = discord.ui.TextInput(
            label=f"Quantity (1 to {parent.most})", default=str(parent.count), max_length=2)
        self.add_item(self.amount)

    async def on_submit(self, interaction):
        typed = self.amount.value.strip()
        if self.parent.done:
            await interaction.response.send_message("This gift is already closed.", ephemeral=True)
        elif not re.fullmatch(r"[0-9]+", typed) or not 1 <= int(typed) <= self.parent.most:
            await interaction.response.send_message(
                f"Enter a number from 1 to {self.parent.most}.", ephemeral=True)
        else:
            self.parent.count = int(typed)
            self.parent.build()
            await interaction.response.edit_message(view=self.parent)


class GiftView(OwnedView):
    def __init__(self, user_id, name, owned):
        super().__init__(user_id, timeout=120)
        self.name, self.owned, self.target, self.count = name, owned, None, 1
        self.most = max(1, min(owned, GIFTS_PER_DAY))
        self.build()

    def build(self):
        self.clear_items()
        self.menu = discord.ui.UserSelect(
            placeholder="Choose a member", default_values=[self.target] if self.target else [])
        self.menu.callback = self.choose
        who_gets = self.target.mention if self.target else "*not chosen yet*"
        self.add_item(luxe(
            discord.ui.Section(
                text(f"## {GIFT_EMOJI} Send a Gift\n**{self.name}**\n-# You own {self.owned}"),
                accessory=discord.ui.Thumbnail("attachment://gift_emoji.png")),
            line(),
            text(f"**Recipient**\u2003{who_gets}"),
            discord.ui.ActionRow(self.menu),
            line(),
            discord.ui.Section(
                text(f"**Quantity**\u2003`{self.count} \u00d7`\n-# Up to {self.most} at a time"),
                accessory=self.button("Change", self.ask_amount, discord.ButtonStyle.primary)),
            line(),
            discord.ui.ActionRow(self.button("Send gift", self.send, discord.ButtonStyle.success),
                                 self.button("Cancel", self.cancel)),
            text("-# This cannot be undone.")))

    async def choose(self, interaction):
        self.target = self.menu.values[0]
        self.build()
        await interaction.response.edit_message(view=self)

    async def ask_amount(self, interaction):
        await interaction.response.send_modal(GiftAmount(self))

    async def send(self, interaction):
        if self.done:
            return
        error = "Pick a member first." if not self.target else await cannot_receive(interaction, self.target)
        if error:
            await interaction.response.send_message(error, ephemeral=True)
            return
        self.done = True
        self.stop()
        await interaction.response.defer()
        count, name = self.count, self.name
        status = await gift(interaction.guild_id, self.user_id, self.target.id, name, count)
        result = {"ok": f"**{count} \u00d7 {name}** sent to {self.target.mention}.",
                  "limit": f"That passes your limit of {GIFTS_PER_DAY} gifted items a day. "
                           "Resets at midnight India time.",
                  "gone": f"You no longer have {count} \u00d7 **{name}**. Nothing was sent."}[status]
        if status != "ok":
            await interaction.edit_original_response(view=notice("Gift", result), attachments=[])
            return
        try:
            file = await deal_file(
                (f"{plain_name(interaction.user)} sends", name),
                (f"{plain_name(self.target)} receives", name),
                GOLD, one_way=True, count=count)
            view = discord.ui.LayoutView(timeout=None)
            view.add_item(luxe(text(f"## {GIFT_EMOJI} Gift Delivered"), line(), picture(),
                               line(), text(result)))
            await interaction.edit_original_response(view=view, attachments=[file])
        except Exception as error:  # the gift already moved, so still say so
            print("Gift picture failed:", error)
            await interaction.edit_original_response(view=notice("Gift sent", result), attachments=[])
        await log_transfer(interaction.guild, "Gift",
                           f"**From:** <@{self.user_id}>\n**To:** {self.target.mention}\n"
                           f"**Item:** {count} \u00d7 {name}")


class TradeView(OwnedView):
    """Step 1: pick a member. Step 2: pick what you want from them."""

    def __init__(self, user_id, name):
        super().__init__(user_id)
        self.name, self.target, self.want = name, None, None
        self.people = discord.ui.UserSelect(placeholder="Trade with who?")
        self.people.callback = self.choose_member
        self.add_item(discord.ui.Container(
            text(f"## {TRADE_EMOJI} Trade {name}\n-# Step 1 of 2: choose a member."), line(),
            discord.ui.ActionRow(self.people), line(),
            discord.ui.ActionRow(self.button("Cancel", self.cancel)),
            accent_colour=discord.Colour.gold()))

    async def choose_member(self, interaction):
        target = self.people.values[0]
        error = await cannot_receive(interaction, target)
        owned = {} if error else await get_inventory(interaction.guild_id, target.id)
        names = [n for n in owned if n not in NO_TRANSFER and n != self.name][:25]
        if not names:
            await interaction.response.send_message(
                error or "They have nothing you can trade for.", ephemeral=True)
            return
        self.target = target
        self.items = discord.ui.Select(
            placeholder="What do you want?", options=[discord.SelectOption(label=n) for n in names])
        self.items.callback = self.choose_item
        self.clear_items()
        self.add_item(discord.ui.Container(
            text(f"## {TRADE_EMOJI} Trade {self.name}\n-# Step 2 of 2: choose what you want from them."), line(),
            text(f"**Partner**\u2003{target.mention}"), discord.ui.ActionRow(self.items), line(),
            discord.ui.ActionRow(self.button("Send offer", self.send, discord.ButtonStyle.success),
                                 self.button("Cancel", self.cancel)),
            accent_colour=discord.Colour.gold()))
        await interaction.response.edit_message(view=self)

    async def choose_item(self, interaction):
        self.want = self.items.values[0]
        await interaction.response.defer()

    async def send(self, interaction):
        if self.done:
            return
        if not self.want:
            await interaction.response.send_message("Pick an item first.", ephemeral=True)
            return
        self.done = True
        self.stop()
        await interaction.response.defer()
        try:
            number = await next_number(interaction.guild_id, "trade")
            offer = TradeOffer(number, interaction.user, self.name, self.target, self.want)
            offer.message = await interaction.channel.send(
                view=offer, file=await offer.file(),
                allowed_mentions=discord.AllowedMentions(users=[self.target]))
            result = f"Offer posted. It expires in {TRADE_SECONDS} seconds."
        except discord.HTTPException:
            self.done = True
            result = "I can't post here. I need Send Messages and Attach Files in this channel."
        await interaction.edit_original_response(view=notice("Trade", result))


class TradeOffer(OwnedView):
    """The public card. Only the person being asked can answer."""

    def __init__(self, number, sender, give, target, want):
        super().__init__(target.id, timeout=TRADE_SECONDS)
        self.sender_id, self.give, self.want, self.message = sender.id, give, want, None
        self.title = f"## Trade Offer #{number:03d}"
        self.sides = ((f"{plain_name(sender)} gives", give), (f"{plain_name(target)} gives", want))
        ends = int(time.time()) + TRADE_SECONDS
        self.add_item(discord.ui.Container(
            text(f"{self.title}\n<@{sender.id}> wants to trade with <@{target.id}>"),
            line(),
            picture(),
            line(),
            discord.ui.ActionRow(self.button("Accept", self.accept, discord.ButtonStyle.success),
                                 self.button("Decline", self.decline, discord.ButtonStyle.danger)),
            text(f"-# Only <@{target.id}> can answer. Expires <t:{ends}:R>."),
            accent_colour=discord.Colour.gold()))

    async def file(self, colour=GOLD, stamp_text=None):
        return await deal_file(*self.sides, colour, stamp_text)

    async def closed(self, body, colour, stamp_text):
        """The finished card and its stamped picture, ready for an edit."""
        view = discord.ui.LayoutView(timeout=None)
        view.add_item(luxe(text(self.title), line(), picture(), line(), text(body),
                           colour=discord.Colour.from_rgb(*colour)))
        return {"view": view, "attachments": [await self.file(colour, stamp_text)]}

    async def interaction_check(self, interaction):
        if not await allowed(interaction):
            return False
        if interaction.user.id != self.user_id:
            await interaction.response.send_message(
                f"Only <@{self.user_id}> can answer this trade.", ephemeral=True)
            return False
        return True

    async def accept(self, interaction):
        if self.done:
            return
        self.done = True
        self.stop()
        await interaction.response.defer()
        if await is_blacklisted(interaction.guild_id, self.sender_id):
            status = "blocked"
        else:
            status = await trade(interaction.guild_id, self.sender_id, self.give, self.user_id, self.want)
        result = {"ok": f"<@{self.sender_id}> got **{self.want}** and <@{self.user_id}> got **{self.give}**.",
                  "limit": f"One of you used all {TRADES_PER_DAY} trades today.",
                  "gone": "One of the items is no longer available.",
                  "blocked": "The sender is blacklisted."}[status]
        look = (GREEN, "TRADED") if status == "ok" else (RED, "FAILED")
        try:
            shown = await interaction.edit_original_response(**await self.closed(result, *look))
        except Exception as error:  # the trade is settled, the picture is optional
            print("Trade picture failed:", error)
            shown = await interaction.edit_original_response(view=notice("Trade", result), attachments=[])
        await shown.delete(delay=BIG_CARD_SECONDS)
        if status == "ok":
            await log_transfer(interaction.guild, "Trade", result)

    async def decline(self, interaction):
        if self.done:
            return
        self.done = True
        self.stop()
        await interaction.response.defer()
        shown = await interaction.edit_original_response(
            **await self.closed("Offer declined. No items moved.", RED, "DECLINED"))
        await shown.delete(delay=BIG_CARD_SECONDS)

    async def on_timeout(self):
        if self.message and not self.done:
            self.done = True
            try:
                await self.message.delete()
            except discord.HTTPException:
                pass


# ==================== blacklist commands
blacklist_group = app_commands.Group(name="blacklist", description="Block members (owner only)", guild_only=True)
remove_group = app_commands.Group(name="remove", description="Remove things (owner only)", guild_only=True)


@blacklist_group.command(name="add", description="Stop a member from using Merchant")
async def blacklist_add(interaction: discord.Interaction, user: discord.User):
    if not has_access(interaction.guild_id, interaction.user.id) or is_owner(user.id):
        await interaction.response.send_message(
            "Only the owner can do that, and owners can't be blacklisted.", ephemeral=True)
        return
    key = owner_key(interaction.guild_id, user.id)
    await blacklist.update_one(key, {"$set": {"at": datetime.now(timezone.utc)}}, upsert=True)
    await autopay.delete_many(key)  # no automatic buying either
    await interaction.response.send_message(f"{user.mention} is now blacklisted.", ephemeral=True)


@remove_group.command(name="blacklist", description="Let a blacklisted member use Merchant again")
async def blacklist_remove(interaction: discord.Interaction, user: discord.User):
    if not has_access(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message("Only the owner can do that.", ephemeral=True)
        return
    result = await blacklist.delete_one(owner_key(interaction.guild_id, user.id))
    reply = "was removed from the blacklist." if result.deleted_count else "was not blacklisted."
    await interaction.response.send_message(f"{user.mention} {reply}", ephemeral=True)


client.tree.add_command(blacklist_group)
client.tree.add_command(remove_group)


# ==================== guide, piro-help, ping, say
GUIDE = """### Merchant Guide
`m bal` or `/balance` - see your Raid Coins
`m give @user 10` - send Raid Coins
`/inventory` - use, gift or trade your items
Buy from the store panel with the **Buy** button.
You can gift 5 items and make 3 trades per day."""

PIRO_LINES = [
    "Help is on the way. Estimated arrival: never.",
    "Have you tried being better at this?",
    "Piro read your request and chose peace.",
    "Error 404: your skills were not found.",
    "I asked a potato for advice. It said you are on your own.",
    "Your help ticket has been safely placed in the bin.",
    "Step one: cry. Step two: there is no step two.",
    "Even the tutorial gave up on you.",
    "Piro is busy. A very important nap is in progress.",
    "Turn yourself off and on again.",
    "The answer was inside you all along. Sadly it was wrong.",
    "You typed that with such confidence. Adorable.",
]


@client.tree.command(name="ping", description="Show the bot's status")
async def ping(interaction: discord.Interaction):
    await interaction.response.defer()
    process = psutil.Process()
    ram = process.memory_info().rss / 1024 ** 2
    cpu = await asyncio.to_thread(process.cpu_percent, 0.5)
    size = (await database.command("dbStats"))["dataSize"] / 1024 ** 2
    seconds = int(time.time() - STARTED)
    uptime = f"{seconds // 3600}h {seconds % 3600 // 60}m {seconds % 60}s"
    members = sum(guild.member_count or 0 for guild in client.guilds)
    body = (f"## 🟢 {client.user.name}\n📊 **Latency:** {client.latency * 1000:.0f} ms\n"
            f"⏱️ **Uptime:** {uptime}\n🖥️ **Resources**\n\u2003▣ RAM: {ram:.0f} MB\n\u2003⚙️ CPU: {cpu:.1f}%\n"
            f"📈 **Size:** {size:.2f} MB data\n🌐 **Servers:** {len(client.guilds)}\n👥 **Members:** {members:,}")
    await interaction.followup.send(view=card(
        text(body), discord.ui.Separator(), text(f"-# {client.user.name}"), color=discord.Colour.green()))


@client.tree.command(name="say", description="[OWN] Make the bot send a message")
@app_commands.describe(message="The message to send", reply_to="Message ID or message link to reply to",
                       attachment="Optional image, GIF or file")
@app_commands.guild_only()
async def say(interaction: discord.Interaction, message: app_commands.Range[str, 1, 2000] = None,
              reply_to: str = None, attachment: discord.Attachment = None):
    if not has_access(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message("Only the owner can do that.", ephemeral=True)
        return
    if not message and not attachment:
        await interaction.response.send_message("Give me a message or an attachment.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    try:
        extra = {}
        if reply_to:
            found = re.fullmatch(r"(?:https://\S*?/channels/\d+/(\d+)/)?(\d+)", reply_to.strip())
            if not found or (found[1] and int(found[1]) != interaction.channel_id):
                await interaction.followup.send("Use a message ID or link from this channel.", ephemeral=True)
                return
            extra["reference"] = interaction.channel.get_partial_message(int(found[2]))
        if attachment:
            extra["file"] = await attachment.to_file()
        await interaction.channel.send(message, **extra)
    except discord.HTTPException as error:
        print("Say failed:", error)
        await interaction.followup.send("I couldn't send it. Check the message ID and my permissions.", ephemeral=True)
        return
    await interaction.followup.send("Sent.", ephemeral=True)


@client.tree.command(name="use-backup", description="Use up one of a member's extra backups (owner only)")
@app_commands.guild_only()
async def use_backup(interaction: discord.Interaction, user: discord.User):
    if not has_access(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    row = await balances.find_one_and_update(
        {"guildId": str(interaction.guild_id), "userId": str(user.id), "extraBackups": {"$gte": 1}},
        {"$inc": {"extraBackups": -1}}, return_document=ReturnDocument.AFTER)
    reply = (f"Used 1. {user.mention} has {row['extraBackups']} left." if row
             else f"{user.mention} has no extra backups.")
    await interaction.followup.send(reply, ephemeral=True)


@client.tree.command(name="reset-rc", description="Reset Raid Coins to 0 (owner only)")
@app_commands.describe(user="Reset one person", everyone="Set to True to reset the whole server")
@app_commands.guild_only()
async def reset_rc_command(interaction: discord.Interaction, user: discord.User = None, everyone: bool = False):
    if not has_access(interaction.guild_id, interaction.user.id):
        await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
        return
    if (user is None) != everyone:  # exactly one of the two
        await interaction.response.send_message("Pick a user, or set everyone to True (not both).", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    count = await reset_rc(interaction.guild_id, interaction.user.id, user.id if user else None)
    await interaction.followup.send(f"Reset {count} balance(s) to 0 RC.", ephemeral=True)


@remove_group.command(name="trust", description="Remove a trusted member (owner only)")
async def remove_trust(interaction: discord.Interaction, user: discord.User):
    await change_trust(interaction, user, False)


# A Render Web Service must answer on a port, or the deploy fails
def keep_port_open():
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class Ping(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"OK")

        def do_HEAD(self):
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", int(os.environ["PORT"])), Ping)
    threading.Thread(target=server.serve_forever, daemon=True).start()


if os.getenv("PORT"):
    keep_port_open()
client.run(os.environ["DISCORD_TOKEN"])
