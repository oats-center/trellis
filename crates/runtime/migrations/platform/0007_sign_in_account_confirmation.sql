ALTER TABLE trellis_platform.installation
    ADD COLUMN skip_account_confirmation BOOLEAN NOT NULL DEFAULT FALSE;
