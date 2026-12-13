# The cards for "m give": confirm, complete, not enough RC
import discord

import db
import shop

ERROR = "⚠️ Something went wrong. Check your balance before trying again."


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
            f"{shop.MONEY_EMOJI} Look At Richie Rich Over Here",
            f"You're trying to give `{amount} RC`, but you only have `{balance} RC` in your wallet. "
            "Go **help** some **raids** first!\n-# Your pockets are looking dangerously empty.")
    if sent + amount > shop.DAILY_LIMIT:
        return notice(
            "⛔ Daily Limit Reached",
            f"You can give `{max(0, shop.DAILY_LIMIT - sent)} RC` more today "
            f"(limit `{shop.DAILY_LIMIT} RC`).\n-# Resets at midnight UTC.")
    return None


class ConfirmView(discord.ui.LayoutView):
    def __init__(self, guild_id, sender, target, amount, balance, sent, infinite):
        super().__init__(timeout=30)
        self.guild_id, self.sender, self.target, self.amount = guild_id, sender, target, amount
        self.message = None
        self.done = False

        total = sent + amount
        percent = total * 100 // shop.DAILY_LIMIT
        bar = ("█" * (percent // 10)).ljust(10, "░")

        after = "∞" if infinite else balance - amount
        daily = "No limit" if infinite else f"`{total} / {shop.DAILY_LIMIT} RC` {bar} {percent}%"

        confirm = discord.ui.Button(label="Confirm", style=discord.ButtonStyle.success)
        cancel = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        confirm.callback = self.confirm
        cancel.callback = self.cancel

        self.add_item(discord.ui.Container(
            discord.ui.Section(
                text(f"## {shop.MONEY_EMOJI} Confirm Transfer\n-# Check the details, then confirm."),
                accessory=discord.ui.Thumbnail(target.display_avatar.url)),
            discord.ui.Separator(),
            text(f"**From:** {sender.mention}\n"
                 f"**To:** {target.mention}\n"
                 f"**Amount:** `{amount} RC` {shop.emoji()}\n"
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
            new_balance = await db.transfer(
                self.guild_id, self.sender.id, self.target.id, self.amount, shop.DAILY_LIMIT)
            if new_balance is None:  # balance or limit changed while waiting
                wallet = await db.get_wallet(self.guild_id, self.sender.id)
                result = problem(*wallet, self.amount) or notice("⚠️ Transfer Failed", "Please try again.")
            else:
                result = notice(
                    f"{shop.TICK_EMOJI} Transfer Complete",
                    f"{self.sender.mention} gave **{self.amount} RC** {shop.emoji()} to {self.target.mention}.\n\n"
                    f"{self.sender.mention} now has `{new_balance} RC`.\n-# Transfers are final.",
                    discord.Colour.green())
            await interaction.edit_original_response(view=result)
        except Exception as error:
            print("Transfer failed:", error)
            await interaction.followup.send(ERROR, ephemeral=True)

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


async def start(client, message, target_id, amount):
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

    balance, sent, infinite = await db.get_wallet(message.guild.id, message.author.id)
    refusal = problem(balance, sent, infinite, amount)
    if refusal:
        await message.reply(view=refusal, mention_author=False)
        return

    view = ConfirmView(message.guild.id, message.author, target, amount, balance, sent, infinite)
    view.message = await message.reply(view=view, mention_author=False)