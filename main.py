# Merchant bot: the whole bot in one file
import asyncio
import io
import os
import random
import re
import time
import uuid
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
store_events = autopays = store_tickets = entitlements = counters = None


async def connect(uri):
    global balances, logs, purchases, panels, stock, store_events, autopays, store_tickets, entitlements, counters
    client = AsyncMongoClient(uri)
    await client.admin.command("ping")
    database = client["merchant"]
    balances = database["balances"]
    logs = database["logs"]
    purchases = database["purchases"]
    panels = database["panels"]
    stock = database["stock"]
    store_events = database["store_events"]
    autopays = database["autopays"]
    store_tickets = database["store_tickets"]
    entitlements = database["entitlements"]
    counters = database["store_counters"]
    await entitlements.create_index([("guildId", 1), ("userId", 1)], unique=True)
    await store_tickets.create_index([("guildId", 1), ("number", 1)], unique=True)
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
        self.add_dynamic_items(StoreBuy, StoreAutoPay, StorePolicy, TicketDelete)  # panel buttons keep working after a restart
        rotate_store.start()
        process_autopay.start()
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
STORE_PERIOD = 7 * 24 * 60 * 60
WEEK_OFFSET = 4 * 24 * 60 * 60
PANEL_LAYOUT = 4
MAX_STOCK = 15
DIRECT_ITEMS = {"VIP Access", "Extra Backup"}
ITEMS = [
    ("VIP Access", 150, "Private lounge and voice access."),
    ("Custom Role", 200, "A role with your chosen name and colour."),
    ("2x RC Boost", 75, "Double Raid Coins for 30 minutes."),
    ("Extra Backup", 100, "One extra backup request slot."),
    ("Date with Piro", 125, "A special date event with Piro."),
    ("Custom Title", 175, "Your own display title."),
    ("Discount Perks", 100, "A store discount perk."),
    ("Early Updates", 125, "Early access to new features."),
    ("Marry Piro", 225, "A server marriage event with Piro."),
    ("Prestige Items", 240, "A rare prestige reward."),
]
ITEM_INDEX = {name: i for i, (name, _, _) in enumerate(ITEMS)}
LOG_CHANNEL = "raid-store-logs"
TICKET_LOG_CHANNEL = "raid-store-ticket-logs"


def store_period(now=None):
    return (int(time.time() if now is None else now) - WEEK_OFFSET) // STORE_PERIOD


def next_reset(period):
    return (period + 1) * STORE_PERIOD + WEEK_OFFSET


def promo_day(period, now=None):
    now = int(time.time() if now is None else now)
    return next_reset(period) - STORE_PERIOD <= now < next_reset(period) - STORE_PERIOD + 86400


def price_for(index, period, now=None):
    base = ITEMS[index][1]
    # Round to the nearest whole RC, with a minimum price of 1 RC.
    return max(1, (base * 33 + 50) // 100) if promo_day(period, now) else base


def matchups(period):
    order = list(range(len(ITEMS)))
    random.Random(1729).shuffle(order)
    rotating = order[1:]
    shift = period % len(rotating)
    rotating = rotating[shift:] + rotating[:shift]
    order = [order[0], *rotating]
    return list(zip(order[:len(order) // 2], reversed(order[len(order) // 2:])))


async def get_stock(guild_id, period):
    key = {"guildId": str(guild_id), "period": period}
    left = {row["item"]: row["left"] async for row in stock.find(key)}
    for i in range(len(ITEMS)):
        if i not in left:
            try:
                await stock.update_one({**key, "item": i},
                    {"$setOnInsert": {"left": random.randint(0, MAX_STOCK)}}, upsert=True)
            except DuplicateKeyError:
                pass
    return {row["item"]: row["left"] async for row in stock.find(key)}


def stock_label(amount):
    return f"{amount} left" if amount else "Sold out"


def draw_panel(pair, amounts, period, promo):
    """Draw each week's matchup with the current prices and stock."""
    from PIL import ImageOps
    folder = Path(__file__).parent
    image = Image.new("RGB", (1600, 800), "#dfc89d")
    d = ImageDraw.Draw(image)
    bold = str(folder / "font_bold.ttf")
    heavy = str(folder / "font_extrabold.ttf")
    def font(size, strong=False):
        return ImageFont.truetype(heavy if strong else bold, size)
    def label(x, y, value, size, fill="#432d1d", strong=False):
        d.text((x, y), value, font=font(size, strong), fill=fill, anchor="mm")
    d.rounded_rectangle((14, 14, 1586, 786), radius=32, outline="#785125", width=4)
    label(800, 53, "THE RAID STORE", 48, strong=True)
    label(800, 104, "Earned in battle. Spent in style.", 24, "#765637")
    if promo:
        d.rounded_rectangle((625, 126, 975, 173), radius=20, fill="#8f3024")
        label(800, 149, "67% OFF · RESTOCK DAY", 22, "#fff0ce", True)
    # Reuse the original item illustrations from the supplied panels.
    art_positions = {}
    original_pairs = [(0, 4), (8, 9), (2, 3), (5, 1), (7, 6)]
    for panel_no, original in enumerate(original_pairs, 1):
        art_positions[original[0]] = (panel_no, (56, 156, 434, 526))
        art_positions[original[1]] = (panel_no, (1166, 156, 1544, 526))
    for i, x, amount in zip(pair, (55, 850), amounts):
        name, base, _ = ITEMS[i]
        d.rounded_rectangle((x, 190, x + 695, 742), radius=28,
                            fill="#f1dfb8", outline="#80572c", width=4)
        num, box = art_positions[i]
        with Image.open(folder / f"panel_{num}.png") as source:
            art = ImageOps.fit(source.convert("RGB").crop(box), (270, 270))
        image.paste(art, (x + 32, 225))
        label(x + 487, 270, "PRICE", 23, "#765637", True)
        price = max(1, (base * 33 + 50) // 100) if promo else base
        label(x + 487, 318, f"{price} RC", 36, "#8f3024", True)
        if promo:
            label(x + 487, 362, f"Was {base} RC", 22, "#765637")
        label(x + 487, 425, "STOCK", 23, "#765637", True)
        label(x + 487, 470, stock_label(amount), 28, "#432d1d", True)
        label(x + 347, 554, name, 38, "#432d1d", True)
        label(x + 347, 620, "Redeem from your inventory", 23, "#765637")
    out = io.BytesIO()
    image.save(out, "PNG", optimize=True)
    out.seek(0)
    return out


panel_lock = asyncio.Lock()


async def matchup_panel(guild_id, period, number):
    left = await get_stock(guild_id, period)
    pair = matchups(period)[number]
    promo = promo_day(period)
    view = discord.ui.LayoutView(timeout=None)
    items = []
    files = []
    gif = Path(__file__).with_name("store.gif")
    if number == 0 and gif.is_file():
        files.append(discord.File(gif, filename="store.gif"))
        gallery = discord.ui.MediaGallery()
        gallery.add_item(media="attachment://store.gif")
        items.append(gallery)
    image = await asyncio.to_thread(draw_panel, pair, [left[i] for i in pair], period, promo)
    filename = f"matchup-{number}.png"
    files.append(discord.File(image, filename=filename))
    gallery = discord.ui.MediaGallery()
    gallery.add_item(media=f"attachment://{filename}")
    items.append(gallery)
    if promo:
        items.append(discord.ui.TextDisplay("**67% off today only** · Ends at 00:00 UTC."))
    for i in pair:
        name, _, description = ITEMS[i]
        items.append(discord.ui.Separator())
        items.append(discord.ui.TextDisplay(
            f"**{name}** · {price_for(i, period)} RC · {stock_label(left[i])}\n-# {description}"))
        items.append(discord.ui.ActionRow(StoreBuy(i, period), StoreAutoPay(i, period)))
    if number == 4:
        reset = next_reset(period)
        items.append(discord.ui.Separator())
        items.append(discord.ui.TextDisplay(f"**Next restock:** <t:{reset}:F> · <t:{reset}:R>"))
        items.append(discord.ui.ActionRow(StorePolicy()))
    view.add_item(discord.ui.Container(*items))
    return view, files


POLICY = """## Policy and Terms
**Purchases** · Check the item, quantity and price before confirming. Purchases are final.
**Inventory** · Use /inventory to view and redeem your own items.
**Redemption** · VIP Access and Extra Backup are recorded immediately. Other items create a fulfilment ticket for the server team.
**Stock** · Shared stock resets Monday at 00:00 UTC. Restock-day prices are 67% off, rounded to whole RC.
**Autopay** · After two confirmations, one item is purchased automatically each week when available and affordable. Disable it with /autopay.
**Fair use** · Report unexpected balances or items to the server team. Abusing bugs may result in corrections.
**No cash value** · RC and items cannot be exchanged for real money.
**Changes** · The server team may update the store and these terms."""


async def ensure_store_channels(guild):
    result = {}
    for name in (LOG_CHANNEL, TICKET_LOG_CHANNEL):
        channel = discord.utils.get(guild.text_channels, name=name)
        if channel is None:
            channel = await guild.create_text_channel(name, reason="Raid Store setup")
        result[name] = channel
    return result


async def emit_store_log(guild, event, user_id, **details):
    """Keep a database record and post a readable Discord log when possible."""
    ticket_event = event in ("Ticket Opened", "Ticket Deleted")
    now = datetime.now(timezone.utc)
    try:
        await store_events.insert_one({"guildId": str(guild.id), "userId": str(user_id),
                                       "event": event, "at": now, **details})
    except Exception as exc:
        print("Could not save store event:", exc)
    try:
        channels = await ensure_store_channels(guild)
        channel = channels[TICKET_LOG_CHANNEL if ticket_event else LOG_CHANNEL]
        stamp = int(now.timestamp())
        lines = [f"**Member:** <@{user_id}>", f"**Time:** <t:{stamp}:F>"]
        for key, value in details.items():
            if value is not None:
                label = re.sub(r"(?<!^)(?=[A-Z])", " ", key).replace("_", " ").title()
                lines.append(f"**{label}:** {value}")
        await channel.send(view=card(text(f"### {event}"), discord.ui.Separator(),
                                     text("\n".join(lines)), color=discord.Colour.dark_grey()))
    except (discord.HTTPException, OSError) as exc:
        print("Could not post store log:", exc)


async def purchase(guild_id, user_id, index, quantity, period, quoted_price=None):
    if period != store_period() or not 0 <= index < len(ITEMS) or quantity < 1:
        return "expired", None
    price = price_for(index, period)
    if quoted_price is not None and price != quoted_price:
        return "expired", None
    name = ITEMS[index][0]
    total = price * quantity
    key = {"guildId": str(guild_id), "userId": str(user_id)}
    item = {"guildId": str(guild_id), "period": period, "item": index}
    if await stock.find_one_and_update({**item, "left": {"$gte": quantity}},
                                       {"$inc": {"left": -quantity}}) is None:
        return "stock", None
    order = uuid.uuid4().hex
    charged = False
    paid = 0
    try:
        row = await balances.find_one_and_update(
            {**key, "$or": [{"infinite": True}, {"rc": {"$gte": total}}]},
            [{"$set": {"rc": {"$cond": [{"$eq": ["$infinite", True]}, "$rc",
                                        {"$subtract": ["$rc", total]}]}}}],
            return_document=ReturnDocument.AFTER)
        if row is None:
            await stock.update_one(item, {"$inc": {"left": quantity}})
            return "poor", None
        paid = 0 if row.get("infinite") else total
        charged = True
        await purchases.insert_many([
            {**key, "item": name, "price": 0 if row.get("infinite") else price,
             "order": order, "period": period, "redeemed": False,
             "at": datetime.now(timezone.utc)} for _ in range(quantity)])
    except Exception:
        await purchases.delete_many({"order": order})
        if charged and paid:
            await balances.update_one(key, {"$inc": {"rc": paid}})
        await stock.update_one(item, {"$inc": {"left": quantity}})
        raise
    await write_log({**key, "item": name, "quantity": quantity}, -paid, row["rc"], user_id)
    return "ok", {"balance": "∞" if row.get("infinite") else row["rc"],
                  "paid": paid, "order": order}


async def finish_purchase(guild, user_id, index, quantity, period, quoted=None, automatic=False):
    status, result = await purchase(guild.id, user_id, index, quantity, period, quoted)
    if status == "ok":
        await emit_store_log(guild, "Purchase", user_id, item=ITEMS[index][0],
                             quantity=quantity, paidRC=result["paid"], balance=result["balance"],
                             order=result["order"], source="Autopay" if automatic else "Buy")
        if automatic:
            await emit_store_log(guild, "Autopay", user_id, item=ITEMS[index][0],
                                 action="Purchased", order=result["order"], paidRC=result["paid"])
    return status, result


class QuantityModal(discord.ui.Modal):
    def __init__(self, index, period):
        super().__init__(title=f"Buy {ITEMS[index][0]}", timeout=120)
        self.index, self.period = index, period
        self.quantity = discord.ui.TextInput(label="Quantity", default="1", max_length=2)
        self.add_item(self.quantity)

    async def on_submit(self, interaction):
        await interaction.response.defer(ephemeral=True, thinking=True)
        typed = self.quantity.value.strip()
        if self.period != store_period() or not typed.isdecimal() or not 1 <= int(typed) <= MAX_STOCK:
            return await interaction.followup.send("The shop changed or the quantity is invalid.", ephemeral=True)
        quantity = int(typed)
        left = (await get_stock(interaction.guild_id, self.period))[self.index]
        rc, _, infinite = await get_wallet(interaction.guild_id, interaction.user.id)
        price = price_for(self.index, self.period)
        if quantity > left:
            view = notice("Not Enough Stock", f"Only {left} left.")
        elif not infinite and rc < price * quantity:
            view = notice("Not Enough RC", f"Cost: {price * quantity} RC. Balance: {rc} RC.")
        else:
            view = BuyConfirm(interaction.user.id, self.index, self.period, quantity, price)
        await interaction.followup.send(view=view, ephemeral=True)


class BuyConfirm(discord.ui.LayoutView):
    def __init__(self, uid, index, period, quantity, price):
        super().__init__(timeout=60)
        self.uid, self.index, self.period, self.quantity, self.price = uid, index, period, quantity, price
        self.done = False
        yes = discord.ui.Button(label="Confirm purchase", style=discord.ButtonStyle.success)
        no = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        yes.callback, no.callback = self.confirm, self.cancel
        self.add_item(discord.ui.Container(
            text(f"### Buy {quantity} × {ITEMS[index][0]}?\n**Total:** {quantity * price} RC"),
            discord.ui.ActionRow(yes, no)))

    async def confirm(self, interaction):
        if self.done or interaction.user.id != self.uid:
            return
        self.done = True
        self.stop()
        await interaction.response.defer()
        try:
            status, result = await finish_purchase(interaction.guild, self.uid, self.index,
                                                    self.quantity, self.period, self.price)
            if status == "ok":
                view = notice("Purchase Complete", f"Added to /inventory. Balance: {result['balance']} RC.")
            else:
                view = notice("Purchase Failed", {"expired": "The price or week changed. Please try again.",
                    "stock": "Not enough stock.", "poor": "You don't have enough RC."}[status])
            await interaction.edit_original_response(view=view)
            if status == "ok":
                await refresh_panels(interaction.guild_id)
        except Exception as exc:
            print("Purchase error:", exc)
            await interaction.edit_original_response(view=notice("Check Your Inventory",
                "The purchase could not be confirmed. Check /inventory and /balance before retrying."))

    async def cancel(self, interaction):
        if self.done or interaction.user.id != self.uid:
            return
        self.done = True
        self.stop()
        await interaction.response.edit_message(view=notice("Cancelled", "Nothing was purchased."))


class StoreBuy(discord.ui.DynamicItem[discord.ui.Button], template=r"store:buy:(?P<item>\d+):(?P<period>\d+)"):
    def __init__(self, item, period):
        super().__init__(discord.ui.Button(label="Buy", style=discord.ButtonStyle.success,
                                           custom_id=f"store:buy:{item}:{period}"))
        self.index, self.period = item, period

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(int(match["item"]), int(match["period"]))

    async def callback(self, interaction):
        if self.period != store_period() or not 0 <= self.index < len(ITEMS):
            return await interaction.response.send_message("The shop just reset.", ephemeral=True)
        await interaction.response.send_modal(QuantityModal(self.index, self.period))


autopay_lock = asyncio.Lock()


def autopay_key(gid, uid, index):
    return f"{gid}:{uid}:{index}"


async def run_autopay(guild, entry):
    """At most one unit per enrolled item per weekly period."""
    async with autopay_lock:
        period = store_period()
        current = await autopays.find_one({"_id": entry["_id"], "active": True})
        if not current or current.get("lastPeriod") == period:
            return
        index, uid = current["item"], int(current["userId"])
        left = (await get_stock(guild.id, period))[index]
        rc, _, infinite = await get_wallet(guild.id, uid)
        price = price_for(index, period)
        if not left or (not infinite and rc < price):
            return
        claim = await autopays.find_one_and_update(
            {"_id": current["_id"], "active": True, "lastPeriod": {"$ne": period}},
            {"$set": {"lastPeriod": period}})
        if not claim:
            return
        try:
            status, _ = await finish_purchase(guild, uid, index, 1, period, price, automatic=True)
        except Exception as exc:
            # An uncertain purchase must not be retried automatically in the same week.
            print("Autopay purchase needs review:", exc)
            return
        if status != "ok":
            await autopays.update_one({"_id": current["_id"]}, {"$unset": {"lastPeriod": ""}})
        else:
            await refresh_panels(guild.id)


class AutoPayConfirm(discord.ui.LayoutView):
    def __init__(self, uid, index, step=1):
        super().__init__(timeout=120)
        self.uid, self.index, self.step, self.done = uid, index, step, False
        yes = discord.ui.Button(label="Continue" if step == 1 else "Enable autopay",
                                style=discord.ButtonStyle.success)
        no = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        yes.callback, no.callback = self.confirm, self.cancel
        price = price_for(index, store_period())
        self.add_item(discord.ui.Container(
            text(f"### Autopay · {ITEMS[index][0]}\n"
                 f"Confirmation {step}/2. Buy one automatically per week when stock and RC are available. "
                 f"Current price is {price} RC, regular price {ITEMS[index][1]} RC. "
                 "If you have insufficient RC, it waits and retries while stock remains. "
                 "Use /autopay to turn it off."),
            discord.ui.ActionRow(yes, no)))

    async def confirm(self, interaction):
        if self.done or interaction.user.id != self.uid:
            return
        self.done = True
        self.stop()
        if self.step == 1:
            return await interaction.response.edit_message(view=AutoPayConfirm(self.uid, self.index, 2))
        await interaction.response.defer()
        key = autopay_key(interaction.guild_id, self.uid, self.index)
        await autopays.update_one({"_id": key}, {"$set": {"guildId": str(interaction.guild_id),
            "userId": str(self.uid), "item": self.index, "active": True}}, upsert=True)
        await emit_store_log(interaction.guild, "Autopay", self.uid,
                             item=ITEMS[self.index][0], action="Enabled")
        await run_autopay(interaction.guild, {"_id": key})
        await interaction.edit_original_response(view=notice("Autopay Enabled",
            "Your purchase runs when affordable and in stock. Use /autopay to disable it."))

    async def cancel(self, interaction):
        if self.done or interaction.user.id != self.uid:
            return
        self.done = True
        self.stop()
        await interaction.response.edit_message(view=notice("Cancelled", "Autopay was not changed."))


class StoreAutoPay(discord.ui.DynamicItem[discord.ui.Button],
                   template=r"store:autopay:(?P<item>\d+):(?P<period>\d+)"):
    def __init__(self, item, period):
        super().__init__(discord.ui.Button(label="Autopay", style=discord.ButtonStyle.primary,
                                           custom_id=f"store:autopay:{item}:{period}"))
        self.index, self.period = item, period

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(int(match["item"]), int(match["period"]))

    async def callback(self, interaction):
        if self.period != store_period() or not 0 <= self.index < len(ITEMS):
            return await interaction.response.send_message("The shop just reset.", ephemeral=True)
        await interaction.response.send_message(view=AutoPayConfirm(interaction.user.id, self.index), ephemeral=True)


class DisableAutoPay(discord.ui.Select):
    def __init__(self, entries):
        super().__init__(placeholder="Choose autopay to disable", options=[
            discord.SelectOption(label=ITEMS[e["item"]][0], value=str(e["item"])) for e in entries])
        self.owner_id = int(entries[0]["userId"])

    async def callback(self, interaction):
        if interaction.user.id != self.owner_id:
            return await interaction.response.send_message("This menu is not yours.", ephemeral=True)
        index = int(self.values[0])
        async with autopay_lock:
            await autopays.update_one({"_id": autopay_key(interaction.guild_id, self.owner_id, index)},
                                      {"$set": {"active": False}})
        await emit_store_log(interaction.guild, "Autopay", self.owner_id, item=ITEMS[index][0], action="Disabled")
        await interaction.response.edit_message(view=notice("Autopay Disabled", ITEMS[index][0]))


@client.tree.command(name="autopay", description="Manage your recurring store purchases")
@app_commands.guild_only()
async def autopay_command(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True, thinking=True)
    entries = [e async for e in autopays.find({"guildId": str(interaction.guild_id),
               "userId": str(interaction.user.id), "active": True})]
    if not entries:
        return await interaction.followup.send(view=notice("Autopay", "No active autopay items."), ephemeral=True)
    view = discord.ui.LayoutView(timeout=180)
    view.add_item(discord.ui.Container(text("### Your Autopay\nChoose an item to disable."),
                                      discord.ui.ActionRow(DisableAutoPay(entries))))
    await interaction.followup.send(view=view, ephemeral=True)


async def get_inventory(guild_id, user_id):
    owned = {}
    async for row in purchases.find({"guildId": str(guild_id), "userId": str(user_id),
                                      "redeemed": {"$ne": True}}):
        name = row.get("item")
        if name in ITEM_INDEX:
            owned[name] = owned.get(name, 0) + 1
    return owned


async def open_store_ticket(guild, uid, name, purchase_id):
    number = await counters.find_one_and_update({"_id": f"tickets:{guild.id}"},
        {"$inc": {"number": 1}}, upsert=True, return_document=ReturnDocument.AFTER)
    number = number["number"]
    category = await guild.create_category(f"Ticket #{number}", reason="Raid Store redemption")
    channel = None
    try:
        channel = await guild.create_text_channel(f"store-ticket-{number}", category=category,
                                                   reason="Raid Store redemption")
        record = {"guildId": str(guild.id), "userId": str(uid), "number": number,
                  "item": name, "channelId": channel.id, "categoryId": category.id,
                  "purchaseId": str(purchase_id), "status": "open",
                  "openedAt": datetime.now(timezone.utc)}
        await store_tickets.insert_one(record)
        await channel.send(view=card(text(f"### Store Ticket #{number}\n"
            f"**Member:** <@{uid}>\n**Item:** {name}\n**Status:** Open\n"
            "The server team can now fulfil this request."),
            discord.ui.ActionRow(TicketDelete(number))))
    except Exception:
        # Keep the category if a channel or record was already created for staff to inspect.
        if channel is None:
            try:
                await category.delete(reason="Incomplete store ticket")
            except discord.HTTPException:
                pass
        raise
    await emit_store_log(guild, "Ticket Opened", uid, ticket=number, item=name,
                         channel=f"<#{channel.id}>", purchase=str(purchase_id))
    return channel, number


async def redeem_item(guild, uid, name):
    if name not in ITEM_INDEX:
        return False, "Unknown item."
    key = {"guildId": str(guild.id), "userId": str(uid)}
    row = await purchases.find_one_and_update(
        {**key, "item": name, "redeemed": {"$ne": True}, "redeeming": {"$ne": True}},
        {"$set": {"redeeming": True}}, return_document=ReturnDocument.AFTER)
    if not row:
        return False, "You have no unredeemed copies of this item."
    try:
        if name in DIRECT_ITEMS:
            update = ({"$set": {"vip": True}} if name == "VIP Access"
                      else {"$inc": {"backupSlots": 1}})
            await entitlements.update_one(key, update, upsert=True)
            delivery = "Direct entitlement recorded"
        else:
            channel, number = await open_store_ticket(guild, uid, name, row["_id"])
            delivery = f"Ticket #{number} · <#{channel.id}>"
        await purchases.update_one({"_id": row["_id"]},
            {"$set": {"redeemed": True, "redeemedAt": datetime.now(timezone.utc)},
             "$unset": {"redeeming": ""}})
    except Exception as exc:
        # Leave the reservation in place if delivery may already have happened.
        print("Redemption needs review:", exc)
        return False, "Redemption needs review. Please contact the server team before retrying."
    await emit_store_log(guild, "Redemption", uid, item=name, quantity=1,
                         delivery=delivery, order=row.get("order"), purchase=str(row["_id"]))
    return True, delivery


class TicketDelete(discord.ui.DynamicItem[discord.ui.Button], template=r"store:ticket-delete:(?P<num>\d+)"):
    def __init__(self, number):
        super().__init__(discord.ui.Button(label="Delete ticket", style=discord.ButtonStyle.danger,
                                           custom_id=f"store:ticket-delete:{number}"))
        self.number = number

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(int(match["num"]))

    async def callback(self, interaction):
        row = await store_tickets.find_one({"guildId": str(interaction.guild_id),
                                           "number": self.number, "status": "open"})
        if not row or interaction.channel_id != row["channelId"]:
            return await interaction.response.send_message("Ticket not found.", ephemeral=True)
        if str(interaction.user.id) != row["userId"] and not is_owner(interaction.user.id):
            return await interaction.response.send_message("Only the purchaser or owner can delete this ticket.",
                                                            ephemeral=True)
        await interaction.response.send_message(view=DeleteTicketConfirm(row, interaction.user.id), ephemeral=True)


class DeleteTicketConfirm(discord.ui.LayoutView):
    def __init__(self, row, uid):
        super().__init__(timeout=60)
        self.row, self.uid, self.done = row, uid, False
        yes = discord.ui.Button(label="Delete permanently", style=discord.ButtonStyle.danger)
        no = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        yes.callback, no.callback = self.confirm, self.cancel
        self.add_item(discord.ui.Container(text(f"### Delete Ticket #{row['number']}?"),
                                           discord.ui.ActionRow(yes, no)))

    async def confirm(self, interaction):
        if self.done or interaction.user.id != self.uid:
            return
        self.done = True
        self.stop()
        await interaction.response.defer(ephemeral=True, thinking=True)
        row = self.row
        channel = interaction.guild.get_channel(row["channelId"])
        if not channel:
            return await interaction.followup.send("Channel already deleted.", ephemeral=True)
        try:
            await channel.delete(reason="Raid Store ticket closed")
        except discord.HTTPException:
            return await interaction.followup.send("Couldn't delete the ticket.", ephemeral=True)
        await store_tickets.update_one({"_id": row["_id"]}, {"$set": {
            "status": "deleted", "deletedBy": str(self.uid), "deletedAt": datetime.now(timezone.utc)}})
        category = interaction.guild.get_channel(row["categoryId"])
        if category and not category.channels:
            try:
                await category.delete(reason="Empty Raid Store ticket category")
            except discord.HTTPException:
                pass
        await emit_store_log(interaction.guild, "Ticket Deleted", int(row["userId"]),
                             ticket=row["number"], item=row["item"], deletedBy=f"<@{self.uid}>",
                             openedAt=str(row["openedAt"]), purchase=row["purchaseId"])
        await interaction.followup.send("Ticket deleted and logged.", ephemeral=True)

    async def cancel(self, interaction):
        if self.done or interaction.user.id != self.uid:
            return
        self.done = True
        self.stop()
        await interaction.response.edit_message(view=notice("Cancelled", "Ticket kept open."))


class InventoryView(discord.ui.LayoutView):
    def __init__(self, uid, owned):
        super().__init__(timeout=180)
        self.uid = uid
        content = "\n".join(f"**{name}** × {count}" for name, count in sorted(owned.items()))
        items = [text(f"### Your Inventory\n{content or 'Nothing here yet. Buy an item from the Raid Store.'}")]
        if owned:
            menu = discord.ui.Select(placeholder="Choose an item to redeem", options=[
                discord.SelectOption(label=f"{name} × {count}", value=name,
                    description=ITEMS[ITEM_INDEX[name]][2][:100]) for name, count in sorted(owned.items())])
            menu.callback = self.pick
            items.append(discord.ui.ActionRow(menu))
            self.menu = menu
        self.add_item(discord.ui.Container(*items))

    async def interaction_check(self, interaction):
        if interaction.user.id != self.uid:
            await interaction.response.send_message("This inventory is not yours.", ephemeral=True)
            return False
        return True

    async def pick(self, interaction):
        await interaction.response.send_message(view=RedeemConfirm(self.uid, self.menu.values[0]), ephemeral=True)


class RedeemConfirm(discord.ui.LayoutView):
    def __init__(self, uid, name):
        super().__init__(timeout=60)
        self.uid, self.name, self.done = uid, name, False
        yes = discord.ui.Button(label="Redeem 1", style=discord.ButtonStyle.success)
        no = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        yes.callback, no.callback = self.confirm, self.cancel
        method = "Recorded directly" if name in DIRECT_ITEMS else "Creates a fulfilment ticket"
        self.add_item(discord.ui.Container(text(f"### Redeem {name}?\n{method}."),
                                           discord.ui.ActionRow(yes, no)))

    async def confirm(self, interaction):
        if self.done or interaction.user.id != self.uid:
            return
        self.done = True
        self.stop()
        await interaction.response.defer()
        try:
            ok, detail = await redeem_item(interaction.guild, self.uid, self.name)
            await interaction.edit_original_response(view=notice("Redeemed" if ok else "Not Redeemed", detail))
        except Exception as exc:
            print("Redemption error:", exc)
            await interaction.edit_original_response(view=notice("Check Redemption",
                "Please contact the server team before retrying."))

    async def cancel(self, interaction):
        if self.done or interaction.user.id != self.uid:
            return
        self.done = True
        self.stop()
        await interaction.response.edit_message(view=notice("Cancelled", "Nothing was redeemed."))


class StorePolicy(discord.ui.DynamicItem[discord.ui.Button], template=r"store:policy"):
    def __init__(self):
        super().__init__(discord.ui.Button(label="Policy and Terms", style=discord.ButtonStyle.secondary,
                                           custom_id="store:policy"))

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls()

    async def callback(self, interaction):
        await interaction.response.send_message(view=card(text(POLICY)), ephemeral=True)


async def refresh_panels(guild_id=None):
    async with panel_lock:
        period = store_period()
        promo = promo_day(period)
        query = {"$or": [{"period": {"$ne": period}}, {"layout": {"$ne": PANEL_LAYOUT}},
                          {"promo": {"$ne": promo}}]} if guild_id is None else {"guildId": str(guild_id)}
        async for panel in panels.find(query):
            try:
                channel = client.get_partial_messageable(panel["channelId"])
                guild_id = panel.get("guildId")
                if guild_id is None:
                    full_channel = await client.fetch_channel(panel["channelId"])
                    guild_id = str(full_channel.guild.id)
                    await panels.update_one({"_id": panel["_id"]}, {"$set": {"guildId": guild_id}})
                message = channel.get_partial_message(panel["messageId"])
                view, files = await matchup_panel(guild_id, period, panel.get("matchup", 0))
                await message.edit(view=view, attachments=files)
                if "matchup" not in panel:
                    # Expand a v3 panel into the five matchup messages once.
                    group = str(panel["_id"])
                    for number in range(1, len(matchups(period))):
                        if await panels.find_one({"legacyGroup": group, "matchup": number}):
                            continue
                        extra_view, extra_files = await matchup_panel(guild_id, period, number)
                        extra = await channel.send(view=extra_view, files=extra_files)
                        await panels.insert_one({"guildId": str(guild_id), "channelId": panel["channelId"],
                            "messageId": extra.id, "legacyGroup": group, "matchup": number,
                            "period": period, "promo": promo, "layout": PANEL_LAYOUT})
                await panels.update_one({"_id": panel["_id"]}, {"$set": {
                    "period": period, "promo": promo, "layout": PANEL_LAYOUT, "matchup": panel.get("matchup", 0)}})
            except discord.NotFound:
                await panels.delete_one({"_id": panel["_id"]})
            except Exception as exc:
                print("Store panel refresh failed:", exc)


@tasks.loop(time=__import__("datetime").time(0, 0, tzinfo=timezone.utc))
async def rotate_store():
    try:
        await refresh_panels()
    except Exception as exc:
        print("Store rotation failed:", exc)


@rotate_store.before_loop
async def before_rotate():
    await client.wait_until_ready()


@tasks.loop(seconds=30)
async def process_autopay():
    try:
        await refresh_panels()
        async for entry in autopays.find({"active": True}):
            guild = client.get_guild(int(entry["guildId"]))
            if guild:
                try:
                    await run_autopay(guild, entry)
                except Exception as exc:
                    print("Autopay check failed:", exc)
    except Exception as exc:
        print("Store background check failed:", exc)


@process_autopay.before_loop
async def before_autopay():
    await client.wait_until_ready()


@client.tree.command(name="paste", description="Post the Raid Store (owner only)")
@app_commands.guild_only()
async def paste(interaction: discord.Interaction):
    if not is_owner(interaction.user.id):
        return await interaction.response.send_message("Only the owner can do that.", ephemeral=True)
    await interaction.response.defer(ephemeral=True, thinking=True)
    try:
        await ensure_store_channels(interaction.guild)
        period = store_period()
        for number in range(len(matchups(period))):
            view, files = await matchup_panel(interaction.guild_id, period, number)
            message = await interaction.channel.send(view=view, files=files)
            await panels.insert_one({"guildId": str(interaction.guild_id), "channelId": message.channel.id,
                "messageId": message.id, "period": period, "layout": PANEL_LAYOUT,
                "promo": promo_day(period), "matchup": number})
    except Exception as exc:
        print("Store post failed:", exc)
        return await interaction.followup.send("Couldn't finish posting the store. Check the bot log.", ephemeral=True)
    await interaction.followup.send("Store posted. Five matchups and two log channels are ready.", ephemeral=True)


@client.tree.command(name="inventory", description="View and redeem your own items")
@app_commands.guild_only()
async def inventory(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True, thinking=True)
    try:
        owned = await get_inventory(interaction.guild_id, interaction.user.id)
        await interaction.followup.send(view=InventoryView(interaction.user.id, owned), ephemeral=True)
    except Exception as exc:
        print("Inventory error:", exc)
        await interaction.followup.send("Couldn't load your inventory. Please try again.", ephemeral=True)


@client.tree.command(name="perks", description="View your directly redeemed store benefits")
@app_commands.guild_only()
async def perks_command(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True, thinking=True)
    row = await entitlements.find_one({"guildId": str(interaction.guild_id),
                                       "userId": str(interaction.user.id)}) or {}
    await interaction.followup.send(view=notice("Your Perks",
        f"**VIP:** {'Active' if row.get('vip') else 'Inactive'}\n"
        f"**Extra backup slots:** {row.get('backupSlots', 0)}"), ephemeral=True)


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


if __name__ == "__main__":
    client.run(os.environ["DISCORD_TOKEN"])
