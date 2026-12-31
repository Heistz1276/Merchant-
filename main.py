# Merchant bot: the whole bot in one file
import asyncio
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

import discord
import psutil
from discord import app_commands
from discord.ext import tasks
from dotenv import load_dotenv
from PIL import Image, ImageDraw, ImageFont
from pymongo import AsyncMongoClient, ReturnDocument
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
database = blacklist = daily = None
STARTED = time.time()


async def connect(uri):
    global balances, logs, purchases, panels, stock, settings, counters, autopay, tickets, database, blacklist, daily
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
async def get_wallet(guild_id, user_id):
    row = await balances.find_one({"guildId": str(guild_id), "userId": str(user_id)}) or {}
    sent = row.get("dailySent", 0) if row.get("dailyDate") == today() else 0
    return row.get("rc", 0), sent, row.get("infinite", False)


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

    # Check and take in one step, so spam-clicking can't spend the same RC twice
    row = await balances.find_one_and_update(
        {**sender, "rc": {"$gte": amount},
         "$or": [{"dailyDate": {"$ne": day}}, {"dailySent": {"$lte": limit - amount}}]},
        [{"$set": {
            "rc": {"$subtract": ["$rc", amount]},
            "dailySent": {"$cond": [{"$eq": ["$dailyDate", day]},
                                    {"$add": ["$dailySent", amount]}, amount]},
            "dailyDate": day,
        }}],
        return_document=ReturnDocument.AFTER,
    )
    if row is None:
        return None

    try:
        received = await balances.find_one_and_update(
            receiver, {"$inc": {"rc": amount}}, upsert=True,
            return_document=ReturnDocument.AFTER)
    except Exception:
        # Give it back if the other person couldn't be paid
        await balances.update_one(sender, {"$inc": {"rc": amount, "dailySent": -amount}})
        raise

    await write_log(sender, -amount, row["rc"], from_id)
    await write_log(receiver, amount, received["rc"], from_id)
    return row["rc"]


# ==================== shop: settings and text commands
PREFIX = "m"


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
# The two newest emoji pictures live here, so main.py is the only file to copy
EMBEDDED_IMAGES = {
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


async def allowed(interaction):
    """False (after telling them) if this person is blacklisted."""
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


BIG_CARD_SECONDS = 5  # the "Richie Rich" and expired cards delete themselves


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
            if new_balance is None:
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
        await message.reply(view=refusal, mention_author=False, delete_after=BIG_CARD_SECONDS)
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


async def staff_role(guild, name):
    """Creates a moderator role if it doesn't exist. Existing roles are left as they are."""
    async with setup_lock:
        if discord.utils.get(guild.roles, name=name) is None:
            await guild.create_role(name=name, permissions=STAFF_ROLES[name], hoist=True)


async def setup_server(guild):
    steps = [(f"{kind} log", log_channel(guild, kind)) for kind in LOG_CHANNELS]
    steps += [("ticket category", ticket_category(guild)), ("VIP lounge", vip_role(guild))]
    steps += [(f"{name} role", staff_role(guild, name)) for name in STAFF_ROLES]
    for label, step in steps:
        try:
            await step
        except Exception as error:
            print(f"Couldn't create the {label} in {guild.name}:", error)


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
            f"**Price each:** `{receipt['price']} RC`{' (67% OFF)' if receipt['sale'] else ''}\n"
            f"**Total paid:** `{receipt['paid']} RC`\n"
            f"**Balance after:** `{receipt['balance']} RC`\n"
            f"**Stock left:** {receipt['left']}/{MAX_STOCK}\n"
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
    channel = await category.create_text_channel(f"ticket-{number:03}-{slug}", overwrites=overwrites)
    now = datetime.now(timezone.utc)
    try:
        await tickets.insert_one({
            "guildId": str(guild.id), "channelId": channel.id, "number": number, "userId": str(member.id),
            "userTag": who(member), "channelName": channel.name,
            "item": row["item"], "order": row.get("order", ""), "createdAt": now, "open": True})
        owners = [i.strip() for i in os.getenv("OWNER_ID", "").split(",") if i.strip()]
        staff = " ".join(f"<@{i}>" for i in owners) or "the team"
        view = discord.ui.LayoutView(timeout=None)
        view.add_item(discord.ui.Container(
            text(f"## Ticket #{number:03} · {row['item']}"),
            discord.ui.Separator(),
            text(f"{member.mention}, thanks for redeeming. Tell us the details here "
                 f"(name, colour, title, time, whatever fits your item).\n**Staff:** {staff}"),
            discord.ui.Separator(),
            discord.ui.ActionRow(TicketDelete()),
            text("-# Only staff can delete this ticket, after your item is delivered."),
            accent_colour=LOG_COLOUR))
        await channel.send(view=view, allowed_mentions=discord.AllowedMentions(users=True))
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


def is_staff(interaction):
    return is_owner(interaction.user.id) or interaction.permissions.manage_channels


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
        if not is_staff(interaction):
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
        if not is_staff(interaction):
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


class Merchant(discord.Client):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True
        # the bot never pings anyone
        super().__init__(intents=intents, allowed_mentions=discord.AllowedMentions.none())
        self.tree = GuardedTree(self)
        self.reposted = set()

    async def setup_hook(self):
        await connect(os.environ["MONGODB_URI"])  # database before commands
        await load_restock_times()
        await repair_empty_stock()
        await self.load_emojis()
        self.add_dynamic_items(StoreBuy, StoreAutopay, StorePolicy, TicketDelete)  # panel buttons keep working after a restart
        rotate_store.start()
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
            "INVENTORY_EMOJI": ("inventory_box", "inventory_emoji.png"),
            "GIFT_EMOJI": ("gift_box", "gift_emoji.png"),
            "TRADE_EMOJI": ("policy_arrows", "policy_emoji.png"),  # swapped on purpose
            "POLICY_EMOJI": ("trade_board", "trade_emoji.png"),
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
            await setup_server(guild)
            if guild.id not in self.reposted:  # on_ready also runs after reconnects
                self.reposted.add(guild.id)
                await post_panel(guild, force=True)

    async def on_guild_join(self, guild):
        await setup_server(guild)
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
    async def on_message(self, message):
        if message.author.bot or not message.guild:
            return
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
            elif not is_owner(message.author.id):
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
    if not is_owner(interaction.user.id):
        await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)  # only you can see the reply
    await interaction.followup.send(
        await set_text(interaction.guild_id, user.id, amount, interaction.user.id),
        ephemeral=True)
    await run_autopay(interaction.guild_id, user.id)


@client.tree.error
async def on_tree_error(interaction, error):
    print(error)
    if interaction.response.is_done():
        await interaction.followup.send(ERROR)
    else:
        await interaction.response.send_message(ERROR, ephemeral=True)


# ==================== The Raid Store
STORE_PERIOD = 7 * 24 * 60 * 60  # the shop resets every week
STORE_TZ = timezone(timedelta(hours=5, minutes=30))  # India time
# so the reset is Monday 00:00 in STORE_TZ
WEEK_OFFSET = 4 * 24 * 60 * 60 - int(STORE_TZ.utcoffset(None).total_seconds())
SALE_LENGTH = 24 * 60 * 60       # the sale lasts the whole restock day
SALE_PERCENT = 67
PANEL_LAYOUT = 6                 # raise this to redraw panels already posted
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
    ("Junior Moderator", 100, "Moderator role with timeout permission."),
    ("Senior Moderator", 150, "Moderator role with timeout and message management."),
    ("Head Moderator", 200, "Moderator role with timeout and kick permissions."),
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
DIRECT_ITEMS = {"VIP Access", "Extra Backup"}

# Which panel picture holds each item: left halves and right halves get mixed every week
LEFT = [(0, 1), (8, 2), (2, 3), (5, 4), (7, 5), (10, 6), (12, 7)]   # (item, panel number)
RIGHT = [(4, 1), (9, 2), (3, 3), (1, 4), (6, 5), (11, 6), (13, 7)]


restocked_at = {}  # guild id -> time of its last /restock; its weeks count from there


async def load_restock_times():
    async for row in settings.find({"restocked_at": {"$exists": True}}):
        restocked_at[row["guildId"]] = row["restocked_at"]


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


def is_sale(guild_id):
    return time.time() - week_start(store_period(guild_id)) < SALE_LENGTH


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
        if row["period"] != period:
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


def draw_panel(period, amounts, sale=False, shift=0):
    """Builds this week's matchup and writes the quantities. Returns PNG bytes."""
    folder = Path(__file__).parent
    first, second = matchup(week_number(period) + shift)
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


async def store_panel(guild_id, period, sale):
    """Returns (view, files) for the store message."""
    shift = await duo_shift(guild_id)
    featured = [item for item, _ in matchup(week_number(period) + shift)]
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
    image = await asyncio.to_thread(draw_panel, period, [left[i] for i in featured], sale, shift)
    items.append(picture(image, "panel.png"))
    if gif.is_file():  # same gif again, under the picture
        items.append(picture(gif, "store_bottom.gif"))
    if sale:
        ends = week_start(period) + SALE_LENGTH
        items.append(discord.ui.Separator())
        items.append(discord.ui.TextDisplay(
            f"## 🔥 {SALE_PERCENT}% OFF — Restock Day!\n-# Sale ends <t:{ends}:R>"))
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
- Stock is limited, shared by the server and restocked weekly.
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
    poor = False
    if left < 1:
        view = sold_out(name, period)
    elif quantity > left:
        view = notice("Not Enough Stock", f"Only `{left}` of **{name}** left.")
    elif not infinite and rc < total:
        view, poor = richie(f"buy {quantity} × **{name}** for `{total} RC`", rc), True
    else:
        view = BuyConfirm(interaction.user.id, index, period, quantity, "∞" if infinite else rc, left, price)
    shown = await interaction.followup.send(view=view, ephemeral=True, wait=True)
    if poor:
        await shown.delete(delay=BIG_CARD_SECONDS)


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

    row, paid, order = None, 0, uuid.uuid4().hex
    at = datetime.now(timezone.utc)
    try:
        row = await balances.find_one_and_update(
            {**key, "$or": [{"infinite": True}, {"rc": {"$gte": total}}]},
            [{"$set": {"rc": {"$cond": [{"$eq": ["$infinite", True]}, "$rc", {"$subtract": ["$rc", total]}]}}}],
            return_document=ReturnDocument.AFTER)
        if row is None:
            await stock.update_one(item, {"$inc": {"left": quantity}})
            return "poor", None

        infinite = row.get("infinite", False)
        paid = 0 if infinite else total
        # one record per unit, so each can be redeemed on its own
        await purchases.insert_many([
            {**key, "item": name, "price": 0 if infinite else price, "order": order,
             "redeemed": False, "at": at} for _ in range(quantity)])
    except Exception:  # undo whatever was already taken
        await purchases.delete_many({"order": order})
        if paid:
            await balances.update_one(key, {"$inc": {"rc": paid}})
        await stock.update_one(item, {"$inc": {"left": quantity}})
        raise
    await write_log({**key, "item": name, "quantity": quantity}, -paid, row["rc"], user_id)
    return "ok", {"item": name, "quantity": quantity, "price": price, "paid": paid, "sale": sale,
                  "balance": "∞" if row.get("infinite", False) else row["rc"],
                  "left": after["left"], "order": order, "at": at}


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
            shown = await interaction.edit_original_response(view=richie(
                f"buy {self.quantity} × **{name}** for `{self.price * self.quantity} RC`", rc))
            await shown.delete(delay=BIG_CARD_SECONDS)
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


# Fires right at 00:00: new stock and sale on Monday, sale removed on Tuesday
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
    if not is_owner(interaction.user.id):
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


@client.tree.command(name="restock", description="Restock the shop with a new duo (owner only)")
@app_commands.guild_only()
@app_commands.describe(amount="Stock for every item. Leave empty for random amounts.")
async def restock(interaction: discord.Interaction, amount: app_commands.Range[int, 1, 99] = None):
    if not is_owner(interaction.user.id):
        await interaction.response.send_message("Only the owner can do that.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    guild_id = str(interaction.guild_id)
    try:
        now = int(time.time())
        await settings.update_one({"guildId": guild_id}, {"$set": {"restocked_at": now}}, upsert=True)
        restocked_at[guild_id] = period = now
        for index in range(len(ITEMS)):
            await stock.update_one(
                {"guildId": guild_id, "period": period, "item": index},
                {"$set": {"left": amount or random.randint(1, MAX_STOCK)}}, upsert=True)
        await next_number(guild_id, "shift")  # move on to the next duo
    except Exception as error:
        print("Restock failed:", error)
        await interaction.followup.send("Restock failed. Please try again.", ephemeral=True)
        return
    await post_panel(interaction.guild, force=True)
    await refresh_panels(guild_id)  # panels posted elsewhere with /paste
    await run_autopay(guild_id)  # anyone waiting for stock gets theirs
    await interaction.followup.send("Restocked with a new duo. The sale is on for 24 hours, "
                                    f"and the next restock is <t:{next_reset(period)}:F>.", ephemeral=True)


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
    if not is_owner(interaction.user.id) or is_owner(user.id):
        await interaction.response.send_message(
            "Only the owner can do that, and owners can't be blacklisted.", ephemeral=True)
        return
    key = owner_key(interaction.guild_id, user.id)
    await blacklist.update_one(key, {"$set": {"at": datetime.now(timezone.utc)}}, upsert=True)
    await autopay.delete_many(key)  # no automatic buying either
    await interaction.response.send_message(f"{user.mention} is now blacklisted.", ephemeral=True)


@remove_group.command(name="blacklist", description="Let a blacklisted member use Merchant again")
async def blacklist_remove(interaction: discord.Interaction, user: discord.User):
    if not is_owner(interaction.user.id):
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
    if not is_owner(interaction.user.id):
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
    if not is_owner(interaction.user.id):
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
    if not is_owner(interaction.user.id):
        await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
        return
    if (user is None) != everyone:  # exactly one of the two
        await interaction.response.send_message("Pick a user, or set everyone to True (not both).", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    count = await reset_rc(interaction.guild_id, interaction.user.id, user.id if user else None)
    await interaction.followup.send(f"Reset {count} balance(s) to 0 RC.", ephemeral=True)


client.run(os.environ["DISCORD_TOKEN"])
