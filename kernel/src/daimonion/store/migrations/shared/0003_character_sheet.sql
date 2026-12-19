-- Shared database, migration 0003: the character sheet.
--
-- The persona: a name, a voice and standing instructions on how to work with
-- the owner. One for the instance. Only the owner changes it, from the command
-- line, over the admin connection; the kernel can read it and no more.
--
-- A change adds a row and the newest row is the sheet, so every earlier
-- version is kept.

CREATE TABLE character_sheets (
    id           uuid        PRIMARY KEY DEFAULT uuidv7(),
    created_at   timestamptz NOT NULL DEFAULT now(),
    name         text        NOT NULL CHECK (name <> ''),
    voice        text        NOT NULL,
    instructions text        NOT NULL
);

GRANT SELECT ON character_sheets TO daimonion_registry;
