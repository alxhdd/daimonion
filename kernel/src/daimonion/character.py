"""The character sheet: a name, a voice and standing instructions on how to work with the owner.

Written from spec/handover.hhhop.

Only the owner changes it, over the admin connection, from the command line.
The running kernel reads it, with a login that can do no more. No model can
change it: the same reason no model can change a rule.
"""

from dataclasses import dataclass

from daimonion.store.database import Connection, Database
from daimonion.store.setup import AdminConnection

SHEET_CHARACTERS = 500
DEFAULT_NAME = "Daimonion"

_NEWEST = "SELECT name, voice, instructions FROM character_sheets ORDER BY id DESC LIMIT 1"


@dataclass(frozen=True)
class CharacterSheet:
    name: str
    voice: str
    instructions: str


class SheetTooLong(ValueError):
    def __init__(self, characters: int) -> None:
        super().__init__(
            f"the character sheet would be {characters} characters long; "
            f"the limit is {SHEET_CHARACTERS}"
        )
        self.characters = characters


def set_character(
    admin: AdminConnection,
    name: str | None = None,
    voice: str | None = None,
    instructions: str | None = None,
) -> CharacterSheet:
    """Change the sheet. A part left out stays as it was; earlier versions are kept."""
    with admin.connect() as conn:
        row = conn.execute(_NEWEST).fetchone()
        held = CharacterSheet(*row) if row else CharacterSheet(DEFAULT_NAME, "", "")
        sheet = CharacterSheet(
            (held.name if name is None else name).strip() or DEFAULT_NAME,
            (held.voice if voice is None else voice).strip(),
            (held.instructions if instructions is None else instructions).strip(),
        )
        characters = len(sheet.name) + len(sheet.voice) + len(sheet.instructions)
        if characters > SHEET_CHARACTERS:
            raise SheetTooLong(characters)
        # A new row and never an update: the newest row is the sheet.
        conn.execute(
            "INSERT INTO character_sheets (name, voice, instructions) VALUES (%s, %s, %s)",
            (sheet.name, sheet.voice, sheet.instructions),
        )
        return sheet


def read_character(admin: AdminConnection) -> CharacterSheet | None:
    """The sheet as the owner's command line shows it. None until one is set."""
    with admin.connect() as conn:
        row = conn.execute(_NEWEST).fetchone()
        return CharacterSheet(*row) if row else None


class CharacterSheets:
    """The running kernel's side: what is the sheet now?"""

    def __init__(self, database: Database) -> None:
        self._database = database

    async def current(self) -> CharacterSheet | None:
        """None until the owner has set one."""

        async def work(conn: Connection) -> CharacterSheet | None:
            cursor = await conn.execute(_NEWEST)
            row = await cursor.fetchone()
            return CharacterSheet(*row) if row else None

        return await self._database.run(work)
