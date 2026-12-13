# Command logic shared by slash and text commands
import os
import re

import db

PREFIX = "m"


def is_owner(user_id):
    owners = [i.strip() for i in os.getenv("OWNER_ID", "").split(",")]
    return str(user_id) in owners


def emoji():
    return os.getenv("RC_EMOJI") or "🪙"


# Turns a normal message into (command, user_id, amount), or None if it isn't one
def parse_text(content):
    text = content.strip()
    if re.fullmatch(r"check\s+bal(ance)?", text, re.I):
        return ("balance", None, None)

    match = re.fullmatch(rf"{PREFIX}\s+(.+)", text, re.I)
    if not match:
        return None
    rest = match[1].strip()

    if re.fullmatch(r"bal|balance|check\s+bal(ance)?", rest, re.I):
        return ("balance", None, None)

    change = re.fullmatch(r"(add|remove)\s+rc\b(.*)", rest, re.I)
    if not change:
        return None
    action = change[1].lower()
    args = re.fullmatch(r"<@!?(\d+)>(?:\s+(\d{1,6}))?", change[2].strip())
    amount = int(args[2] or 1) if args else 0
    if not 1 <= amount <= 100000:
        return ("usage", action, None)
    return (action, int(args[1]), amount)


async def balance_text(guild_id, user_id, name):
    rc = await db.get_balance(guild_id, user_id)
    return f"{emoji()} | **{name}**, you have __**{rc}**__ **RC**!"


async def change_text(guild_id, action, user_id, amount, by_id):
    signed = amount if action == "add" else -amount
    rc = await db.change_balance(guild_id, user_id, signed, by_id)
    verb = f"Added **{amount} RC** to" if action == "add" else f"Removed **{amount} RC** from"
    return f"{emoji()} | {verb} <@{user_id}>. Balance: __**{rc}**__ **RC**"
