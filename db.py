# Everything that talks to the database lives here.
from datetime import datetime, timezone

from pymongo import AsyncMongoClient, ReturnDocument

balances = None
logs = None


async def connect(uri):
    global balances, logs
    client = AsyncMongoClient(uri)
    await client.admin.command("ping")
    database = client["merchant"]
    balances = database["balances"]
    logs = database["logs"]
    # One balance per person per server, never duplicates
    await balances.create_index([("guildId", 1), ("userId", 1)], unique=True)


async def get_balance(guild_id, user_id):
    row = await balances.find_one({"guildId": str(guild_id), "userId": str(user_id)})
    return row["rc"] if row else 0


# amount can be negative. The balance never goes below 0.
# The database does the maths in one step, so two commands can't overwrite each other.
async def change_balance(guild_id, user_id, amount, by_id):
    key = {"guildId": str(guild_id), "userId": str(user_id)}
    row = await balances.find_one_and_update(
        key,
        [{"$set": {"rc": {"$max": [0, {"$add": [{"$ifNull": ["$rc", 0]}, amount]}]}}}],
        upsert=True,
        return_document=ReturnDocument.AFTER,
    )
    # History of every change, so you can check who did what
    try:
        await logs.insert_one({**key, "amount": amount, "newBalance": row["rc"],
                               "byId": str(by_id), "at": datetime.now(timezone.utc)})
    except Exception as error:
        print("Log failed:", error)
    return row["rc"]
