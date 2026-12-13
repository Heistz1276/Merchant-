import os

import discord
from aiohttp import web
from discord import app_commands
from dotenv import load_dotenv

import db
import shop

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
        # Small web page so Render (and your cron job) can ping the bot
        app = web.Application()
        app.router.add_get("/", lambda request: self.alive())
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", int(os.getenv("PORT", "3000"))).start()

        await db.connect(os.environ["MONGODB_URI"])  # database before commands
        await self.tree.sync()

    async def alive(self):
        return web.Response(text="Merchant is alive")

    async def on_ready(self):
        print(f"Logged in as {self.user}")

    # Text commands: "check bal", "m bal", "m add rc @user 5"
    async def on_message(self, message):
        if message.author.bot or not message.guild:
            return
        command = shop.parse_text(message.content)
        if not command:
            return
        action, target_id, amount = command

        try:
            if action == "balance":
                name = discord.utils.escape_markdown(message.author.display_name)
                reply = await shop.balance_text(message.guild.id, message.author.id, name)
            elif not shop.is_owner(message.author.id):
                reply = "❌ Only the owner can do that."
            elif action == "usage":
                reply = f"Use: `{shop.PREFIX} {target_id} rc @user [amount]`"
            else:
                reply = await shop.change_text(message.guild.id, action, target_id, amount, message.author.id)
        except Exception as error:
            print(error)
            reply = ERROR
        await message.reply(reply, mention_author=False)


client = Merchant()


# Slash commands: /balance, /add rc, /remove rc
@client.tree.command(name="balance", description="Check your Raid Coin balance")
@app_commands.guild_only()
async def balance(interaction: discord.Interaction):
    await interaction.response.defer()
    name = discord.utils.escape_markdown(interaction.user.display_name)
    await interaction.followup.send(await shop.balance_text(interaction.guild_id, interaction.user.id, name))


async def slash_change(interaction, action, user, amount):
    if not shop.is_owner(interaction.user.id):
        await interaction.response.send_message("❌ Only the owner can do that.", ephemeral=True)
        return
    await interaction.response.defer()
    await interaction.followup.send(
        await shop.change_text(interaction.guild_id, action, user.id, amount, interaction.user.id))


add = app_commands.Group(name="add", description="Add Raid Coins", guild_only=True)
remove = app_commands.Group(name="remove", description="Remove Raid Coins", guild_only=True)


@add.command(name="rc", description="Add Raid Coins (owner only)")
async def add_rc(interaction: discord.Interaction, user: discord.User,
                 amount: app_commands.Range[int, 1, 100000] = 1):
    await slash_change(interaction, "add", user, amount)


@remove.command(name="rc", description="Remove Raid Coins (owner only)")
async def remove_rc(interaction: discord.Interaction, user: discord.User,
                    amount: app_commands.Range[int, 1, 100000] = 1):
    await slash_change(interaction, "remove", user, amount)


client.tree.add_command(add)
client.tree.add_command(remove)


@client.tree.error
async def on_tree_error(interaction, error):
    print(error)
    if interaction.response.is_done():
        await interaction.followup.send(ERROR)
    else:
        await interaction.response.send_message(ERROR, ephemeral=True)


client.run(os.environ["DISCORD_TOKEN"])
