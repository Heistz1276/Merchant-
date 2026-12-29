# Merchant bot: the whole bot in one file
import asyncio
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


async def connect(uri):
    global balances, logs, purchases, panels, stock, settings, counters, autopay, tickets, social_offers, social_blacklist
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
    social_offers = database["social_offers"]
    social_blacklist = database["social_blacklist"]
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
    if amount <= 0 or from_id == to_id:
        return None
    day = today()
    sender = {"guildId": str(guild_id), "userId": str(from_id)}
    receiver = {"guildId": str(guild_id), "userId": str(to_id)}

    # Infinite RC: nothing is taken and there's no daily limit
    if (await get_wallet(guild_id, from_id))[2]:
        received = await balances.find_one_and_update(
            receiver, {"$inc": {"rc": amount}}, upsert=True,
            return_document=ReturnDocument.AFTER)
        await write_log(receiver, amount, received["rc"], from_id)
        return "∞"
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


# Returns the card explaining why this can't be sent, or None if it can
def problem(balance, sent, infinite, amount):
    if infinite:
        return None
    if balance < amount:
        return notice(
            f"{MONEY_EMOJI} Look At Richie Rich Over Here",
            f"You're trying to give `{amount} RC`, but you only have `{balance} RC` in your wallet. "
            "Go **help** some **raids** first!\n-# Your pockets are looking dangerously empty.")
    if sent + amount > DAILY_LIMIT:
        return notice(
            "⛔ Daily Limit Reached",
            f"You can give `{max(0, DAILY_LIMIT - sent)} RC` more today "
            f"(limit `{DAILY_LIMIT} RC`).\n-# Resets at midnight UTC.")
    return None


class ConfirmView(discord.ui.LayoutView):
    def __init__(self, guild_id, sender, target, amount, balance, sent, infinite):
        super().__init__(timeout=30)
        self.guild_id, self.sender, self.target, self.amount = guild_id, sender, target, amount
        self.message = None
        self.done = False

        total = sent + amount
        percent = total * 100 // DAILY_LIMIT
        bar = ("█" * (percent // 10)).ljust(10, "░")

        after = "∞" if infinite else balance - amount
        daily = "No limit" if infinite else f"`{total} / {DAILY_LIMIT} RC` {bar} {percent}%"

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
            await interaction.edit_original_response(view=result)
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
            view=notice("✖️ Transfer Cancelled", "No RC was moved."))

    async def on_timeout(self):
        if not self.finish() or not self.message:
            return
        try:
            await self.message.edit(view=notice("⏱️ Transfer Expired", "No RC was moved."))
        except discord.HTTPException as error:
            print("Couldn't expire the card:", error)


async def start_transfer(client, message, target_id, amount):
    async def say(content):
        await message.reply(content, mention_author=False)

    if target_id == message.author.id:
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
    refusal = problem(balance, sent, infinite, amount)
    if refusal:
        await message.reply(view=refusal, mention_author=False)
        return

    view = ConfirmView(message.guild.id, message.author, target, amount, balance, sent, infinite)
    view.message = await message.reply(view=view, mention_author=False)


# ==================== channels and roles (the bot creates all of them)
LOG_CATEGORY = "Merchant Logs"
LOG_CHANNELS = {
    "purchase": "purchase-logs",
    "redeem": "redeem-logs",
    "ticket_open": "ticket-open-logs",
    "ticket_delete": "ticket-delete-logs",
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
        await (await log_channel(guild, "ticket_open")).send(view=log)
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
        await (await log_channel(guild, "ticket_delete")).send(view=log)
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

    async def callback(self, interaction):
        if not is_staff(interaction):
            await interaction.response.send_message("Only staff can delete tickets.", ephemeral=True)
            return
        await interaction.response.send_message(view=TicketDeleteConfirm(), ephemeral=True)


class TicketDeleteConfirm(discord.ui.LayoutView):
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
        self.tree = app_commands.CommandTree(self)

    async def setup_hook(self):
        await connect(os.environ["MONGODB_URI"])  # database before commands
        await repair_empty_stock()
        await self.load_emojis()
        self.add_dynamic_items(StoreBuy, StoreAutopay, StorePolicy, TicketDelete, TradeDecision)  # panel buttons keep working after a restart
        rotate_store.start()
        midnight_restock.start()
        expire_trades.start()
        await self.tree.sync()

    # The emojis belong to the bot itself, so they work in every server
    async def load_emojis(self):
        files = {  # variable name: (emoji name, image file)
            "RC_EMOJI": ("rc", "rc_emoji.png"),
            "MONEY_EMOJI": ("money_wings", "money_wings.gif"),
            "TICK_EMOJI": ("blue_tick", "blue_tick.gif"),
            "INVENTORY_EMOJI": ("inventory_box", "inventory_emoji.png"),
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

    async def on_guild_join(self, guild):
        await setup_server(guild)

    # A ticket channel deleted by hand is still logged
    async def on_guild_channel_delete(self, channel):
        ticket = await close_ticket(channel.id)
        if ticket:
            await log_ticket_delete(channel.guild, ticket, "Removed by hand in Discord")

    # Text commands: "check bal", "m bal", "m give @user 1rc", "m infinite @user"
    async def on_message(self, message):
        if message.author.bot or not message.guild:
            return
        if message.content.strip().casefold() in {"!guide", "?guide", "!commands", "?commands", "!help", "?help", "m guide", "m commands"}:
            await message.reply(view=card(text(GUIDE)), mention_author=False)
            return
        command = parse_text(message.content)
        if not command:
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
PANEL_LAYOUT = 5                 # raise this to redraw panels already posted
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


def store_period():
    return (int(time.time()) - WEEK_OFFSET) // STORE_PERIOD


def next_reset(period):
    return (period + 1) * STORE_PERIOD + WEEK_OFFSET


# The two (item, panel) picks for a week. No item shows two weeks in a row,
# and all 49 pairs appear before any pair repeats.
def matchup(period):
    cycle, week = divmod(period, len(LEFT))
    return LEFT[week], RIGHT[(week + cycle) % len(RIGHT)]


def is_sale():
    return time.time() - next_reset(store_period() - 1) < SALE_LENGTH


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
    period = store_period()
    start = datetime.fromtimestamp(next_reset(period - 1), timezone.utc)
    async for row in stock.find({"period": period, "left": 0}):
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


def draw_panel(period, amounts, sale=False):
    """Builds this week's matchup and writes the quantities. Returns PNG bytes."""
    folder = Path(__file__).parent
    (left_item, left_panel), (right_item, right_panel) = matchup(period)
    image = Image.open(folder / f"panel_{left_panel}.png").convert("RGB")
    other = Image.open(folder / f"panel_{right_panel}.png").convert("RGB")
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


async def store_panel(guild_id, period, sale):
    """Returns (view, files) for the store message."""
    featured = [item for item, _ in matchup(period)]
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
    image = await asyncio.to_thread(draw_panel, period, [left[i] for i in featured], sale)
    items.append(picture(image, "panel.png"))
    if gif.is_file():  # same gif again, under the picture
        items.append(picture(gif, "store_bottom.gif"))
    if sale:
        ends = next_reset(period - 1) + SALE_LENGTH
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


async def refresh_panels(guild_id=None):
    """Redraws panels: one server's after a purchase, or any from an older week."""
    async with panel_lock:
        period, sale = store_period(), is_sale()
        query = {} if guild_id else {"$or": [
            {"period": {"$ne": period}}, {"sale": {"$ne": sale}}, {"layout": {"$ne": PANEL_LAYOUT}}]}
        async for panel in panels.find(query):
            try:
                server = panel.get("guildId")
                if server is None:  # panels posted before this update
                    channel = await client.fetch_channel(panel["channelId"])
                    server = str(channel.guild.id)
                    await panels.update_one({"_id": panel["_id"]}, {"$set": {"guildId": server}})
                if guild_id and server != str(guild_id):
                    continue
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


def sold_out(name):
    return notice("Sold Out", f"**{name}** is sold out.\n-# Restocks <t:{next_reset(store_period())}:R>.")


class QuantityModal(discord.ui.Modal):
    def __init__(self, index, period):
        super().__init__(title=f"Buy {ITEMS[index][0]}", timeout=120)
        self.index, self.period = index, period
        self.quantity = discord.ui.TextInput(label="Quantity", placeholder="Enter a number", default="1", max_length=2)
        self.add_item(self.quantity)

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
    price = price_of(index, is_sale())
    if period != store_period():
        return await say("The shop just reset. Try again in a minute.")
    if not re.fullmatch(r"[0-9]+", typed) or int(typed) < 1:
        return await say("Enter a whole number, 1 or more.")
    quantity = int(typed)
    left = (await get_stock(interaction.guild_id, period))[index]
    rc, _, infinite = await get_wallet(interaction.guild_id, interaction.user.id)
    total = price * quantity
    if left < 1:
        view = sold_out(name)
    elif quantity > left:
        view = notice("Not Enough Stock", f"Only `{left}` of **{name}** left.")
    elif not infinite and rc < total:
        view = notice("Not Enough RC", f"{quantity} × **{name}** costs `{total} RC`. You have `{rc} RC`.")
    else:
        view = BuyConfirm(interaction.user.id, index, period, quantity, "∞" if infinite else rc, left, price)
    await interaction.followup.send(view=view, ephemeral=True)


async def purchase(guild_id, user_id, index, quantity, period, price):
    """Returns (status, receipt). Status is "ok", "expired", "price", "stock" or "poor"."""
    if await is_blacklisted(guild_id, user_id):
        return "blocked", None
    if period != store_period():
        return "expired", None
    if price != price_of(index, is_sale()):  # the sale ended while they were deciding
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


class InventoryView(discord.ui.LayoutView):
    """Private inventory with redemption, gift, trade and waiting autopays."""
    def __init__(self, user_id, owned, waiting, backups, page=0):
        super().__init__(timeout=180)
        self.user_id, self.owned = user_id, owned
        self.waiting, self.backups = waiting, backups
        ordered = sorted(owned, key=lambda n: (n not in DIRECT_ITEMS, n))
        pages = max(1, (len(ordered) + 2) // 3)
        self.page = max(0, min(page, pages - 1))
        intro = "Press a button to use an item." if owned else "Nothing here yet. Buy something from the store."
        if backups:
            intro += f"\n**Extra backup requests ready:** {backups}"
        c = discord.ui.Container(text(f"### {INVENTORY_EMOJI} Your Inventory\n{intro}"))
        for name in ordered[self.page * 3:self.page * 3 + 3]:
            direct = name in DIRECT_ITEMS
            use = discord.ui.Button(label="Redeem" if direct else "Open Ticket",
                style=discord.ButtonStyle.success if direct else discord.ButtonStyle.primary,
                disabled=name not in ITEM_INDEX)
            use.callback = self.picker(name)
            c.add_item(discord.ui.Separator())
            how = "Delivered instantly" if direct else "Staff deliver it in a ticket"
            c.add_item(discord.ui.Section(text(f"**{name}** × {owned[name]}\n-# {how}"), accessory=use))
            if name in ITEM_INDEX:
                gift = discord.ui.Button(label="Gift", style=discord.ButtonStyle.secondary)
                trade = discord.ui.Button(label="Trade", style=discord.ButtonStyle.primary)
                async def gift_click(interaction, item=name):
                    await interaction.response.send_modal(SocialModal(item, "gift"))
                async def trade_click(interaction, item=name):
                    await interaction.response.send_modal(SocialModal(item, "trade"))
                gift.callback, trade.callback = gift_click, trade_click
                c.add_item(discord.ui.ActionRow(gift, trade))
        if pages > 1:
            prev = discord.ui.Button(label="Previous", disabled=self.page == 0)
            nxt = discord.ui.Button(label="Next", disabled=self.page == pages - 1)
            async def previous(interaction):
                await interaction.response.edit_message(view=InventoryView(user_id, owned, waiting, backups, self.page - 1))
            async def following(interaction):
                await interaction.response.edit_message(view=InventoryView(user_id, owned, waiting, backups, self.page + 1))
            prev.callback, nxt.callback = previous, following
            c.add_item(text(f"-# Page {self.page + 1}/{pages}"))
            c.add_item(discord.ui.ActionRow(prev, nxt))
        if waiting:
            lines = "\n".join(f"**{ITEMS[i][0]}** · `{ITEMS[i][1]} RC`" for i in waiting)
            self.menu = discord.ui.Select(placeholder="Turn off an autopay...", options=[
                discord.SelectOption(label=ITEMS[i][0], value=str(i)) for i in waiting])
            self.menu.callback = self.stop_autopay
            c.add_item(discord.ui.Separator())
            c.add_item(text(f"**Waiting for autopay**\n{lines}"))
            c.add_item(discord.ui.ActionRow(self.menu))
        self.add_item(c)

    async def interaction_check(self, interaction):
        return interaction.user.id == self.user_id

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
    if await is_blacklisted(guild.id, member.id):
        return "You are blacklisted from the store."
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


class RedeemConfirm(discord.ui.LayoutView):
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
        if await is_blacklisted(guild_id, buyer):
            continue
        period, price = store_period(), price_of(order["item"], is_sale())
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
        await refresh_panels(guild_id)


async def run_autopay(guild_id, user_id=None):
    try:
        async with autopay_lock:
            await buy_waiting(guild_id, user_id)
    except Exception as error:  # autopay must never break what triggered it
        print("Autopay failed:", error)


class AutopayConfirm(discord.ui.LayoutView):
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
        if await is_blacklisted(interaction.guild_id, self.user_id):
            return await interaction.edit_original_response(view=notice("Autopay Unavailable", "You are blacklisted from the store."))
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
            need = waiting["maxPrice"] if not is_sale() else price_of(self.index, True)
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


class BuyConfirm(discord.ui.LayoutView):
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
        if status != "ok":
            reason = {"expired": "The shop reset. No RC was taken.",
                      "price": "The price changed. No RC was taken, press Buy again.",
                      "stock": f"Not enough **{name}** left. No RC was taken.",
                      "poor": "You don't have enough RC.",
                      "blocked": "You are blacklisted from the store."}[status]
            await interaction.edit_original_response(view=notice("Purchase Failed", reason))
            return
        await interaction.edit_original_response(view=notice(
            "Purchase Complete",
            f"**{self.quantity} × {name}** added to your inventory. Redeem it with `/inventory`.\n"
            f"**Balance left:** `{receipt['balance']} RC`"))
        await log_purchase(interaction.guild, interaction.user, receipt)
        try:
            await refresh_panels(interaction.guild_id)  # show the new quantity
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

    async def callback(self, interaction):
        if self.period != store_period():
            await interaction.response.send_message("The shop just reset. Try again in a minute.", ephemeral=True)
            return
        await interaction.response.send_modal(QuantityModal(self.index, self.period))


class StorePolicy(discord.ui.DynamicItem[discord.ui.Button], template=r"store:policy"):
    def __init__(self):
        super().__init__(discord.ui.Button(label="Policy and Terms", style=discord.ButtonStyle.secondary,
                                           custom_id="store:policy"))

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls()

    async def callback(self, interaction):
        await interaction.response.send_message(view=card(text(POLICY)), ephemeral=True)


@tasks.loop(seconds=60)
async def rotate_store():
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
        period, sale = store_period(), is_sale()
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
    await interaction.followup.send(view=view, ephemeral=True)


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



async def emit_store_log(guild, event, user_id, **details):
    """Social and moderation events use the existing redemption log channel."""
    try:
        number = await next_number(guild.id, "social")
        now = datetime.now(timezone.utc)
        lines = [f"**Member:** <@{user_id}>", f"**Time:** {stamp(now)}"]
        for key, value in details.items():
            if value is not None:
                label = re.sub(r"(?<!^)(?=[A-Z])", " ", key).replace("_", " ").title()
                lines.append(f"**{label}:** {value}")
        view = log_card(f"{event} #{number:03}", "\n".join(lines), footer="Merchant activity")
        await (await log_channel(guild, "redeem")).send(view=view)
    except Exception as error:
        print("Social log failed:", error)


# ==================== gifting, trading and help
ITEM_INDEX = {name: i for i, (name, _, _) in enumerate(ITEMS)}
social_offers = social_blacklist = None


def blacklist_key(guild_id, user_id):
    return f"{guild_id}:{user_id}"


async def is_blacklisted(guild_id, user_id, session=None):
    return await social_blacklist.find_one({"_id": blacklist_key(guild_id, user_id)}, session=session) is not None


async def social_available(guild_id, *user_ids, session=None):
    for uid in user_ids:
        if await is_blacklisted(guild_id, uid, session):
            raise ValueError("A member is blacklisted from the Raid Store.")


async def move_inventory(session, guild_id, sender, receiver, item, quantity):
    query = {"guildId": str(guild_id), "userId": str(sender), "item": item,
             "redeemed": {"$ne": True}, "redeeming": {"$ne": True}}
    rows = await purchases.find(query, {"_id": 1}, session=session).limit(quantity).to_list(length=quantity)
    if len(rows) != quantity:
        raise ValueError(f"<@{sender}> no longer has {quantity} × {item}.")
    ids = [r["_id"] for r in rows]
    result = await purchases.update_many({**query, "_id": {"$in": ids}},
        {"$set": {"userId": str(receiver), "transferredAt": datetime.now(timezone.utc)},
         "$push": {"previousOwners": str(sender)}}, session=session)
    if result.modified_count != quantity:
        raise ValueError("An item changed while the offer was being completed.")


async def complete_social(offer_id, actor_id):
    """Move all items together in a MongoDB transaction."""
    async def transaction(session):
        now = time.time()
        row = await social_offers.find_one({"_id": offer_id}, session=session)
        if not row or row["status"] != "pending" or row["expiresAt"] <= now:
            raise ValueError("This offer has expired or is already closed.")
        expected = row["sender"] if row["kind"] == "gift" else row["recipient"]
        if str(actor_id) != expected:
            raise ValueError("This offer is not yours to confirm.")
        await social_available(row["guildId"], row["sender"], row["recipient"], session=session)
        changed = await social_offers.update_one(
            {"_id": offer_id, "status": "pending", "expiresAt": {"$gt": now}},
            {"$set": {"status": "completed", "completedAt": now}}, session=session)
        if changed.modified_count != 1:
            raise ValueError("This offer is already closed.")
        await move_inventory(session, row["guildId"], row["sender"], row["recipient"],
                             row["offerItem"], row["offerQuantity"])
        if row["kind"] == "trade":
            await move_inventory(session, row["guildId"], row["recipient"], row["sender"],
                                 row["wantItem"], row["wantQuantity"])
        return row

    async with purchases.database.client.start_session() as session:
        return await session.with_transaction(transaction)


async def new_social_offer(gid, sender, recipient, item, quantity, want=None, want_quantity=1):
    if sender == recipient or item not in ITEM_INDEX or not 1 <= quantity <= MAX_STOCK:
        raise ValueError("Choose another member, a valid item and a quantity from 1 to 15.")
    if want is not None and (want not in ITEM_INDEX or want == item or not 1 <= want_quantity <= MAX_STOCK):
        raise ValueError("Choose a different requested item and a quantity from 1 to 15.")
    await social_available(gid, sender, recipient)
    owned = await get_inventory(gid, sender)
    if owned.get(item, 0) < quantity:
        raise ValueError("You do not have enough of that item.")
    number = await counters.find_one_and_update({"_id": f"social:{gid}"},
        {"$inc": {"number": 1}}, upsert=True, return_document=ReturnDocument.AFTER)
    row = {"_id": uuid.uuid4().hex, "number": number["number"], "guildId": str(gid),
           "sender": str(sender), "recipient": str(recipient), "offerItem": item,
           "offerQuantity": quantity, "kind": "trade" if want else "gift", "status": "pending",
           "createdAt": time.time(), "expiresAt": time.time() + 60}
    if want:
        row.update(wantItem=want, wantQuantity=want_quantity)
    await social_offers.insert_one(row)
    return row


def trade_card(row, status="Pending"):
    return card(
        text(f"### Trade Offer #{row['number']:03d}"),
        discord.ui.Separator(),
        text(f"**<@{row['sender']}> gives**\n{row['offerQuantity']} × {row['offerItem']}\n\n"
             f"**<@{row['recipient']}> gives**\n{row['wantQuantity']} × {row['wantItem']}"),
        discord.ui.Separator(),
        text(f"**Status:** {status}\n-# Only the recipient can answer. Expires <t:{int(row['expiresAt'])}:R>."),
        *([discord.ui.ActionRow(TradeDecision(row["_id"], "accept"), TradeDecision(row["_id"], "decline"))]
          if status == "Pending" else []), color=discord.Colour.dark_grey())


async def log_social(row, event):
    guild = client.get_guild(int(row["guildId"]))
    if guild:
        await emit_store_log(guild, event, int(row["sender"]), recipient=f"<@{row['recipient']}>",
            item=row["offerItem"], quantity=row["offerQuantity"], requestedItem=row.get("wantItem"),
            requestedQuantity=row.get("wantQuantity"), reference=f"#{row['number']:03d}")


class TradeDecision(discord.ui.DynamicItem[discord.ui.Button],
                    template=r"store:trade:(?P<id>[0-9a-f]{32}):(?P<act>accept|decline)"):
    def __init__(self, offer_id, act):
        self.offer_id, self.act = offer_id, act
        super().__init__(discord.ui.Button(label=act.title(),
            style=discord.ButtonStyle.success if act == "accept" else discord.ButtonStyle.danger,
            custom_id=f"store:trade:{offer_id}:{act}"))

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(match["id"], match["act"])

    async def callback(self, interaction):
        await interaction.response.defer()
        row = await social_offers.find_one({"_id": self.offer_id})
        if not row or str(interaction.user.id) != row["recipient"]:
            return await interaction.followup.send("This offer is not yours.", ephemeral=True)
        if row["status"] != "pending" or row["expiresAt"] <= time.time():
            status = row["status"].title() if row["status"] != "pending" else "Expired"
            return await interaction.edit_original_response(view=trade_card(row, status))
        if self.act == "decline":
            changed = await social_offers.update_one({"_id": self.offer_id, "status": "pending",
                "expiresAt": {"$gt": time.time()}}, {"$set": {"status": "declined"}})
            status = "Declined" if changed.modified_count else "Closed"
        else:
            try:
                row = await complete_social(self.offer_id, interaction.user.id)
                status = "Completed"
            except ValueError as exc:
                return await interaction.followup.send(str(exc), ephemeral=True)
            except Exception as exc:
                print("Trade completion failed:", exc)
                return await interaction.followup.send("Trade could not be confirmed. Contact the server team.",
                                                       ephemeral=True)
        await interaction.edit_original_response(view=trade_card(row, status))
        await log_social(row, f"Trade {status}")


@tasks.loop(seconds=5)
async def expire_trades():
    try:
        async for row in social_offers.find({"kind": "trade", "status": "pending",
                                              "expiresAt": {"$lte": time.time()}}):
            changed = await social_offers.update_one({"_id": row["_id"], "status": "pending"},
                                                    {"$set": {"status": "expired"}})
            if not changed.modified_count:
                continue
            if row.get("dmChannel") and row.get("dmMessage"):
                try:
                    channel = client.get_partial_messageable(row["dmChannel"])
                    await channel.get_partial_message(row["dmMessage"]).edit(view=trade_card(row, "Expired"))
                except discord.HTTPException:
                    pass
    except Exception as exc:
        print("Trade expiry check failed:", exc)


@expire_trades.before_loop
async def before_expire_trades():
    await client.wait_until_ready()


async def resolve_recipient(guild, value):
    match = re.fullmatch(r"(?:<@!?(\d+)>|(\d+))", str(value).strip())
    if not match:
        raise ValueError("Enter a member mention or Discord user ID.")
    uid = int(match[1] or match[2])
    member = guild.get_member(uid)
    if member is None:
        try:
            member = await guild.fetch_member(uid)
        except discord.HTTPException:
            raise ValueError("That member could not be found in this server.") from None
    if member.bot:
        raise ValueError("Choose a member, not a bot.")
    return member


async def send_trade(guild, sender, recipient, item, quantity, want, want_quantity):
    row = await new_social_offer(guild.id, sender, recipient.id, item, quantity, want, want_quantity)
    try:
        message = await recipient.send(view=trade_card(row))
    except discord.HTTPException:
        await social_offers.update_one({"_id": row["_id"], "status": "pending"}, {"$set": {"status": "undelivered"}})
        raise ValueError("The recipient could not receive the DM. No items were moved.") from None
    await social_offers.update_one({"_id": row["_id"]}, {"$set": {
        "dmChannel": message.channel.id, "dmMessage": message.id}})
    await log_social(row, "Trade Offered")
    return row


class GiftConfirm(discord.ui.LayoutView):
    def __init__(self, uid, target, item, quantity, step=1):
        super().__init__(timeout=120)
        self.uid, self.target, self.item, self.quantity, self.step = uid, target, item, quantity, step
        self.done = False
        yes = discord.ui.Button(label="Continue" if step == 1 else "Send gift", style=discord.ButtonStyle.success)
        no = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        yes.callback, no.callback = self.confirm, self.cancel
        self.add_item(discord.ui.Container(text(f"### Gift {quantity} × {item}\n"
            f"**To:** {target.mention}\n**Confirmation:** {step}/2\n"
            "-# This transfer cannot be undone."), discord.ui.ActionRow(yes, no)))

    async def confirm(self, interaction):
        if self.done or interaction.user.id != self.uid:
            return
        self.done = True
        self.stop()
        if self.step == 1:
            return await interaction.response.edit_message(
                view=GiftConfirm(self.uid, self.target, self.item, self.quantity, 2))
        await interaction.response.defer()
        try:
            row = await new_social_offer(interaction.guild_id, self.uid, self.target.id, self.item, self.quantity)
            row = await complete_social(row["_id"], self.uid)
            await log_social(row, "Gift Completed")
            result = notice("Gift Sent", f"{self.quantity} × {self.item} sent to {self.target.mention}.")
        except ValueError as exc:
            result = notice("Gift Not Sent", str(exc))
        except Exception as exc:
            print("Gift completion failed:", exc)
            result = notice("Check Gift Status", "Check your inventory before retrying. Contact the server team if needed.")
        await interaction.edit_original_response(view=result)

    async def cancel(self, interaction):
        if self.done or interaction.user.id != self.uid:
            return
        self.done = True
        self.stop()
        await interaction.response.edit_message(view=notice("Cancelled", "No gift was sent."))


def canonical_item(value):
    return next((name for name in ITEM_INDEX if name.casefold() == value.strip().casefold()), None)


class SocialModal(discord.ui.Modal):
    def __init__(self, item, kind):
        super().__init__(title=f"{kind.title()} {item}"[:45], timeout=180)
        self.item, self.kind = item, kind
        self.recipient = discord.ui.TextInput(label="Recipient mention or user ID", max_length=32)
        self.quantity = discord.ui.TextInput(label="Quantity to give", default="1", max_length=2)
        self.add_item(self.recipient)
        self.add_item(self.quantity)
        if kind == "trade":
            self.want = discord.ui.TextInput(label="Item you want", placeholder="Exact store item name", max_length=40)
            self.want_quantity = discord.ui.TextInput(label="Quantity you want", default="1", max_length=2)
            self.add_item(self.want)
            self.add_item(self.want_quantity)

    async def on_submit(self, interaction):
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            target = await resolve_recipient(interaction.guild, self.recipient.value)
            qty = int(self.quantity.value)
            if not 1 <= qty <= MAX_STOCK or target.id == interaction.user.id:
                raise ValueError("Choose another member and a quantity from 1 to 15.")
            await social_available(interaction.guild_id, interaction.user.id, target.id)
            if self.kind == "gift":
                return await interaction.followup.send(
                    view=GiftConfirm(interaction.user.id, target, self.item, qty), ephemeral=True)
            wanted = canonical_item(self.want.value)
            if not wanted:
                raise ValueError("Enter the exact name of a store item.")
            row = await send_trade(interaction.guild, interaction.user.id, target, self.item, qty,
                                   wanted, int(self.want_quantity.value))
            await interaction.followup.send(f"Trade #{row['number']:03d} sent by DM. It expires in 60 seconds.",
                                              ephemeral=True)
        except ValueError as exc:
            await interaction.followup.send(str(exc), ephemeral=True)
        except Exception as exc:
            print("Social request failed:", exc)
            await interaction.followup.send("Could not send the request. Check your inventory before retrying.",
                                              ephemeral=True)


ITEM_CHOICES = [app_commands.Choice(name=name, value=name) for name in ITEM_INDEX]


@client.tree.command(name="gift", description="Gift an unredeemed inventory item")
@app_commands.guild_only()
@app_commands.choices(item=ITEM_CHOICES)
async def gift_command(interaction: discord.Interaction, user: discord.Member, item: app_commands.Choice[str],
                       quantity: app_commands.Range[int, 1, 15] = 1):
    if user.bot or user.id == interaction.user.id:
        return await interaction.response.send_message("Choose another human member.", ephemeral=True)
    await interaction.response.send_message(view=GiftConfirm(interaction.user.id, user, item.value, quantity),
                                             ephemeral=True)


@client.tree.command(name="trade", description="Send a 60-second item trade request")
@app_commands.guild_only()
@app_commands.choices(offer=ITEM_CHOICES, want=ITEM_CHOICES)
async def trade_command(interaction: discord.Interaction, user: discord.Member,
                        offer: app_commands.Choice[str], want: app_commands.Choice[str],
                        offer_quantity: app_commands.Range[int, 1, 15] = 1,
                        want_quantity: app_commands.Range[int, 1, 15] = 1):
    if user.bot:
        return await interaction.response.send_message("Choose a human member.", ephemeral=True)
    await interaction.response.defer(ephemeral=True, thinking=True)
    try:
        row = await send_trade(interaction.guild, interaction.user.id, user, offer.value, offer_quantity,
                               want.value, want_quantity)
        await interaction.followup.send(f"Trade #{row['number']:03d} sent by DM. Expires in 60 seconds.",
                                          ephemeral=True)
    except ValueError as exc:
        await interaction.followup.send(str(exc), ephemeral=True)


@client.tree.command(name="blacklist", description="Exclude a member from the Raid Store (owner only)")
@app_commands.guild_only()
async def blacklist_command(interaction: discord.Interaction, user: discord.Member, reason: str = "No reason given"):
    if not is_owner(interaction.user.id):
        return await interaction.response.send_message("Only the owner can do that.", ephemeral=True)
    await interaction.response.defer(ephemeral=True, thinking=True)
    await social_blacklist.update_one({"_id": blacklist_key(interaction.guild_id, user.id)},
        {"$set": {"guildId": str(interaction.guild_id), "userId": str(user.id), "reason": reason[:300],
                  "by": str(interaction.user.id), "at": datetime.now(timezone.utc)}}, upsert=True)
    await emit_store_log(interaction.guild, "Blacklisted", user.id, reason=reason[:300],
                         by=f"<@{interaction.user.id}>")
    await interaction.followup.send(f"{user.mention} was blacklisted from the store.", ephemeral=True)


remove_group = app_commands.Group(name="remove", description="Remove a store restriction")


@remove_group.command(name="blacklist", description="Remove a store blacklist entry (owner only)")
async def remove_blacklist(interaction: discord.Interaction, user: discord.Member):
    if not interaction.guild_id or not is_owner(interaction.user.id):
        return await interaction.response.send_message("Only the server owner of the bot can do that.", ephemeral=True)
    await interaction.response.defer(ephemeral=True, thinking=True)
    result = await social_blacklist.delete_one({"_id": blacklist_key(interaction.guild_id, user.id)})
    if result.deleted_count:
        await emit_store_log(interaction.guild, "Blacklist Removed", user.id, by=f"<@{interaction.user.id}>")
    await interaction.followup.send("Blacklist removed." if result.deleted_count else "No blacklist entry found.",
                                      ephemeral=True)


client.tree.add_command(remove_group)


GUIDE = """### Merchant Commands
**Store**
/inventory · View, redeem, gift or trade your items.
/gift · Send an item with two confirmations.
/trade · Send a 60-second trade offer by DM.
/inventory · Turn off waiting autopays.

**Raid Coins**
/balance · Check RC.
`m bal` · Check your balance.
`m give @user 10rc` · Give RC.
**Owner**
/paste · Post the store.
/set-rc · Set a balance.
/reset-rc · Reset balances.
/use-backup · Use an extra backup slot.
/blacklist · Exclude a member from the store.
/remove blacklist · Remove the exclusion.
**Help**
/ping · Bot latency and developer.
/commands · Show this guide."""


@client.tree.command(name="commands", description="Show the Merchant command guide")
async def commands_command(interaction: discord.Interaction):
    await interaction.response.send_message(view=card(text(GUIDE)), ephemeral=True)


@client.tree.command(name="guide", description="Show the Merchant guide")
async def guide_command(interaction: discord.Interaction):
    await interaction.response.send_message(view=card(text(GUIDE)), ephemeral=True)


@client.tree.command(name="ping", description="Show Merchant latency and developer")
async def ping_command(interaction: discord.Interaction):
    latency = round(client.latency * 1000)
    view = card(text("### Merchant Status"), discord.ui.Separator(),
        text(f"**Status:** Online\n**Latency:** {latency} ms\n**Developer:** <@1104824804315508866>"),
        discord.ui.ActionRow(discord.ui.Button(label="Developer Profile",
            url="https://discord.com/users/1104824804315508866")))
    await interaction.response.send_message(view=view)


if __name__ == "__main__":
    client.run(os.environ["DISCORD_TOKEN"])

