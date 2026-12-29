# Merchant bot: the whole bot in one file
import asyncio
import io
import os
import random
import re
import time
from datetime import datetime, timezone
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
weekly = None


async def connect(uri):
    global balances, logs, purchases, panels, stock, weekly
    client = AsyncMongoClient(uri)
    await client.admin.command("ping")
    database = client["merchant"]
    balances = database["balances"]
    logs = database["logs"]
    purchases = database["purchases"]
    panels = database["panels"]
    stock = database["stock"]
    weekly = database["weekly"]
    await stock.create_index([("guildId", 1), ("period", 1), ("item", 1)], unique=True)
    await weekly.create_index([("guildId", 1), ("userId", 1), ("period", 1)], unique=True)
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
        await self.load_emojis()
        self.add_dynamic_items(StoreBuy, StoreSelect)  # panel buttons keep working after a restart
        rotate_store.start()
        await self.tree.sync()

    # The emojis belong to the bot itself, so they work in every server
    async def load_emojis(self):
        files = {  # variable name: (emoji name, image file)
            "RC_EMOJI": ("rc", "rc_emoji.png"),
            "MONEY_EMOJI": ("money_wings", "money_wings.gif"),
            "TICK_EMOJI": ("blue_tick", "blue_tick.gif"),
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

    # Text commands: "check bal", "m bal", "m give @user 1rc", "m infinite @user"
    async def on_message(self, message):
        if message.author.bot or not message.guild:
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


@client.tree.error
async def on_tree_error(interaction, error):
    print(error)
    if interaction.response.is_done():
        await interaction.followup.send(ERROR)
    else:
        await interaction.response.send_message(ERROR, ephemeral=True)


# ==================== The Raid Store
STORE_PERIOD = 7 * 24 * 60 * 60  # the shop resets every week
WEEK_OFFSET = 4 * 24 * 60 * 60   # so the reset is Monday 00:00 UTC
WEEKLY_LIMIT = 2                 # purchases per person per week
MAX_STOCK = 15                   # each item restocks with 0 to this many

# (name, price, description). The panel pictures show these prices, so change both together.
ITEMS = [
    ("VIP Access", 150, "Private lounge and voice channel."),
    ("Custom Role", 400, "Your own role with the name and colour you pick."),
    ("2x RC Boost", 75, "Double coins for 30 minutes."),
    ("Extra Backup", 300, "One extra backup request."),
    ("Date with Piro", 25, "A special date event with Piro."),
    ("Custom Title", 600, "Show off your own title."),
    ("Discount Perks", 100, "Cheaper prices in the store."),
    ("Early Updates", 500, "See new features first."),
    ("Marry Piro", 50, "Server marriage with Piro."),
    ("Prestige Items", 200, "Rare rewards for legends."),
]
FEATURED = [(0, 4), (8, 9), (2, 3), (5, 1), (7, 6)]  # same order as panel_1.png to panel_5.png


def store_period():
    return (int(time.time()) - WEEK_OFFSET) // STORE_PERIOD


def next_reset(period):
    return (period + 1) * STORE_PERIOD + WEEK_OFFSET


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
                                           {"$setOnInsert": {"left": random.randint(0, MAX_STOCK)}},
                                           upsert=True)
                except DuplicateKeyError:
                    pass
        left = {row["item"]: row["left"] async for row in stock.find(key)}
    return left


async def bought_this_week(guild_id, user_id, period):
    row = await weekly.find_one({"guildId": str(guild_id), "userId": str(user_id), "period": period}) or {}
    return row.get("count", 0)


def stock_label(amount):
    return f"{amount} left" if amount else "Sold out"


def draw_panel(number, amounts):
    """Writes the quantity on both info cards. Returns the picture as PNG bytes."""
    folder = Path(__file__).parent
    image = Image.open(folder / f"panel_{number + 1}.png").convert("RGB")
    draw = ImageDraw.Draw(image)

    label = ImageFont.truetype(str(folder / "font_bold.ttf"), 17)
    value = ImageFont.truetype(str(folder / "font_extrabold.ttf"), 31)

    for x, amount in zip((591, 1001), amounts):  # left card, right card
        draw.text((x, 384), "QUANTITY", font=label, fill=(108, 80, 48), anchor="mm")
        draw.text((x, 420), stock_label(amount), font=value,
                  fill=(56, 36, 18) if amount else (139, 44, 30), anchor="mm")
    buffer = io.BytesIO()
    image.save(buffer, "PNG")
    buffer.seek(0)
    return buffer


async def store_panel(guild_id, period):
    """Returns (view, files) for the store message."""
    number = period % len(FEATURED)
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
    image = await asyncio.to_thread(draw_panel, number, [left[i] for i in FEATURED[number]])
    items.append(picture(image, "panel.png"))
    if gif.is_file():  # same gif again, under the picture
        items.append(picture(gif, "store_bottom.gif"))
    for i in FEATURED[number]:  # name on the left, Buy button on the right
        name, price, _ = ITEMS[i]
        items.append(discord.ui.Separator())
        items.append(discord.ui.Section(
            discord.ui.TextDisplay(f"**{name}**\n`{price} RC` · {stock_label(left[i])}"),
            accessory=StoreBuy(i, period)))
    items.append(discord.ui.Separator())
    items.append(discord.ui.TextDisplay(
        f"**Restock** <t:{next_reset(period)}:R>\n-# {WEEKLY_LIMIT} purchases per person each week."))
    items.append(discord.ui.ActionRow(StoreSelect(left)))
    view.add_item(discord.ui.Container(*items))
    return view, files


panel_lock = asyncio.Lock()  # one update at a time, so old stock never overwrites new


async def refresh_panels(guild_id=None):
    """Redraws panels: one server's after a purchase, or any from an older week."""
    async with panel_lock:
        period = store_period()
        query = {} if guild_id else {"period": {"$ne": period}}
        async for panel in panels.find(query):
            try:
                server = panel.get("guildId")
                if server is None:  # panels posted before this update
                    channel = await client.fetch_channel(panel["channelId"])
                    server = str(channel.guild.id)
                    await panels.update_one({"_id": panel["_id"]}, {"$set": {"guildId": server}})
                if guild_id and server != str(guild_id):
                    continue
                view, files = await store_panel(server, period)
                message = client.get_partial_messageable(panel["channelId"]).get_partial_message(panel["messageId"])
                await message.edit(view=view, attachments=files)
                await panels.update_one({"_id": panel["_id"]}, {"$set": {"period": period}})
            except discord.NotFound:
                await panels.delete_one({"_id": panel["_id"]})  # the panel was deleted
            except Exception as error:
                print("Couldn't update a store panel:", error)


def refusal_for(name, left, used):
    """The card explaining why this can't be bought, or None."""
    if used >= WEEKLY_LIMIT:
        return notice("Weekly Limit Reached",
                      f"You've already bought {WEEKLY_LIMIT} items this week.\n"
                      f"-# Resets <t:{next_reset(store_period())}:R>.")
    if left < 1:
        return notice("Sold Out", f"**{name}** is sold out.\n-# Restocks <t:{next_reset(store_period())}:R>.")
    return None


async def offer(interaction, index):
    """Private confirm card before any RC is taken."""
    name, price, description = ITEMS[index]
    period = store_period()
    left = (await get_stock(interaction.guild_id, period))[index]
    used = await bought_this_week(interaction.guild_id, interaction.user.id, period)
    rc, _, infinite = await get_wallet(interaction.guild_id, interaction.user.id)
    view = refusal_for(name, left, used)
    if view is None:
        if not infinite and rc < price:
            view = notice("Not Enough RC", f"**{name}** costs `{price} RC`. You have `{rc} RC`.")
        else:
            view = BuyConfirm(interaction.user.id, index, "∞" if infinite else rc, left, used)
    await interaction.followup.send(view=view, ephemeral=True)


async def purchase(guild_id, user_id, index):
    """Returns (status, balance). Status is "ok", "limit", "sold_out" or "poor"."""
    name, price, _ = ITEMS[index]
    period = store_period()
    key = {"guildId": str(guild_id), "userId": str(user_id)}
    week = {**key, "period": period}
    await get_stock(guild_id, period)
    item = {"guildId": str(guild_id), "period": period, "item": index}

    # Each step checks and takes at once, so spam-clicking can't get extra
    try:
        await weekly.update_one(week, {"$setOnInsert": {"count": 0}}, upsert=True)
    except DuplicateKeyError:
        pass
    if await weekly.find_one_and_update(
            {**week, "count": {"$lt": WEEKLY_LIMIT}}, {"$inc": {"count": 1}}) is None:
        return "limit", None

    took_stock, row, paid = False, None, 0
    try:
        took_stock = await stock.find_one_and_update(
            {**item, "left": {"$gt": 0}}, {"$inc": {"left": -1}}) is not None
        if not took_stock:
            await weekly.update_one(week, {"$inc": {"count": -1}})
            return "sold_out", None

        row = await balances.find_one_and_update(
            {**key, "$or": [{"infinite": True}, {"rc": {"$gte": price}}]},
            [{"$set": {"rc": {"$cond": [{"$eq": ["$infinite", True]}, "$rc", {"$subtract": ["$rc", price]}]}}}],
            return_document=ReturnDocument.AFTER)
        if row is None:
            await stock.update_one(item, {"$inc": {"left": 1}})
            await weekly.update_one(week, {"$inc": {"count": -1}})
            return "poor", None

        paid = 0 if row.get("infinite", False) else price
        await purchases.insert_one({**key, "item": name, "price": paid,
                                    "at": datetime.now(timezone.utc)})
    except Exception:  # undo whatever was already taken
        if paid:
            await balances.update_one(key, {"$inc": {"rc": paid}})
        if took_stock:
            await stock.update_one(item, {"$inc": {"left": 1}})
        await weekly.update_one(week, {"$inc": {"count": -1}})
        raise
    await write_log({**key, "item": name}, -paid, row["rc"], user_id)
    return "ok", "∞" if row.get("infinite", False) else row["rc"]


# Built from the purchase records, so the same item stacks
async def get_inventory(guild_id, user_id):
    """Returns {item name: quantity}."""
    owned = {}
    async for row in purchases.find({"guildId": str(guild_id), "userId": str(user_id)}):
        owned[row["item"]] = owned.get(row["item"], 0) + 1
    return owned


class BuyConfirm(discord.ui.LayoutView):
    def __init__(self, user_id, index, balance, left, used):
        super().__init__(timeout=60)
        self.user_id, self.index, self.done = user_id, index, False
        name, price, description = ITEMS[index]
        yes = discord.ui.Button(label="Confirm", style=discord.ButtonStyle.success)
        no = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        yes.callback, no.callback = self.confirm, self.cancel
        self.add_item(discord.ui.Container(
            text(f"### Buy {name}?\n{description}\n\n**Price:** `{price} RC`\n**Your balance:** `{balance} RC`\n"
                 f"**In stock:** `{left}`\n**Your purchases left this week:** `{WEEKLY_LIMIT - used}`"),
            discord.ui.ActionRow(yes, no)))

    async def confirm(self, interaction):
        if self.done or interaction.user.id != self.user_id:
            return
        self.done = True
        self.stop()
        await interaction.response.defer()
        name, price, _ = ITEMS[self.index]
        try:
            status, balance = await purchase(interaction.guild_id, self.user_id, self.index)
        except Exception as error:
            print("Purchase failed:", error)
            await interaction.edit_original_response(view=notice("Purchase Failed", "Check your balance and try again."))
            return
        if status == "poor":
            await interaction.edit_original_response(view=notice("Not Enough RC", f"**{name}** costs `{price} RC`."))
            return
        if status != "ok":
            await interaction.edit_original_response(view=refusal_for(
                name, 0, WEEKLY_LIMIT if status == "limit" else 0))
            return
        await interaction.edit_original_response(view=notice(
            "Purchase Complete",
            f"You bought **{name}**. It's in your `/inventory`.\n**Balance left:** `{balance} RC`"))
        try:  # public receipt, so the owner sees what to hand out
            await interaction.channel.send(view=notice(
                "New Purchase", f"{interaction.user.mention} bought **{name}** for `{price} RC`."))
        except discord.HTTPException as error:
            print("Couldn't post the receipt:", error)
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
        await interaction.response.defer(ephemeral=True, thinking=True)
        if self.period != store_period():
            await interaction.followup.send("The featured items just changed. Try again in a minute.", ephemeral=True)
            return
        await offer(interaction, self.index)


class StoreSelect(discord.ui.DynamicItem[discord.ui.Select], template=r"store:pick"):
    def __init__(self, left=None):
        super().__init__(discord.ui.Select(
            custom_id="store:pick", placeholder="Browse all items",
            options=[discord.SelectOption(label=f"{name} - {price} RC" + (f" ({stock_label(left[i])})" if left else ""), value=str(i), description=description)
                     for i, (name, price, description) in enumerate(ITEMS)]))

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls()

    async def callback(self, interaction):
        await interaction.response.defer(ephemeral=True, thinking=True)
        await offer(interaction, int(self.item.values[0]))


@tasks.loop(seconds=60)
async def rotate_store():
    try:
        await refresh_panels()
    except Exception as error:
        print("Store rotation failed:", error)


@rotate_store.before_loop
async def before_rotate():
    await client.wait_until_ready()


@client.tree.command(name="paste", description="Post the Raid Store panel here (owner only)")
@app_commands.guild_only()
async def paste(interaction: discord.Interaction):
    if not is_owner(interaction.user.id):
        await interaction.response.send_message("Only the owner can do that.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    try:
        period = store_period()
        view, files = await store_panel(interaction.guild_id, period)
        message = await interaction.channel.send(view=view, files=files)
        await panels.insert_one({"guildId": str(interaction.guild_id), "channelId": message.channel.id, "messageId": message.id, "period": period})
    except Exception as error:
        print("Paste failed:", error)
        await interaction.followup.send(
            "I couldn't post the store. Check the panel images and my channel permissions.", ephemeral=True)
        return
    await interaction.followup.send("Store posted.", ephemeral=True)


@client.tree.command(name="inventory", description="See the items you bought from the Raid Store")
@app_commands.guild_only()
async def inventory(interaction: discord.Interaction, user: discord.User = None):
    await interaction.response.defer()
    target = user or interaction.user
    name = discord.utils.escape_markdown(target.display_name)
    owned = await get_inventory(interaction.guild_id, target.id)
    lines = "\n".join(f"**{item}** × {count}" for item, count in sorted(owned.items()))
    await interaction.followup.send(view=notice(f"🎒 {name}'s Inventory", lines or "Nothing here yet."))


client.run(os.environ["DISCORD_TOKEN"])
