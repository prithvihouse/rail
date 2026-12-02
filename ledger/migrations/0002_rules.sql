-- Every journal entry must balance (debits = credits) and have postings.
-- The check is a DEFERRED constraint trigger, so it runs at COMMIT, after
-- all postings of the entry have been inserted.
CREATE FUNCTION check_entry_balanced(entry bigint) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    debits  bigint;
    credits bigint;
BEGIN
    SELECT coalesce(sum(amount_cents) FILTER (WHERE side = 'debit'), 0),
           coalesce(sum(amount_cents) FILTER (WHERE side = 'credit'), 0)
      INTO debits, credits
      FROM postings WHERE entry_id = entry;
    IF debits = 0 OR debits <> credits THEN
        RAISE EXCEPTION 'journal entry % is unbalanced: debits % credits %', entry, debits, credits;
    END IF;
END $$;

CREATE FUNCTION posting_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM check_entry_balanced(NEW.entry_id);
    RETURN NULL;
END $$;

CREATE FUNCTION entry_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM check_entry_balanced(NEW.id);
    RETURN NULL;
END $$;

CREATE CONSTRAINT TRIGGER postings_balanced
    AFTER INSERT ON postings
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION posting_balanced();

CREATE CONSTRAINT TRIGGER entries_balanced
    AFTER INSERT ON journal_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION entry_balanced();

-- Ledger rows are append-only. A wrong entry is fixed by posting a new,
-- reversing entry, never by editing history.
CREATE FUNCTION reject_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is not allowed', TG_TABLE_NAME, TG_OP;
END $$;

CREATE TRIGGER journal_entries_append_only
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION reject_change();
CREATE TRIGGER journal_entries_no_truncate
    BEFORE TRUNCATE ON journal_entries
    FOR EACH STATEMENT EXECUTE FUNCTION reject_change();
CREATE TRIGGER postings_append_only
    BEFORE UPDATE OR DELETE ON postings
    FOR EACH ROW EXECUTE FUNCTION reject_change();
CREATE TRIGGER postings_no_truncate
    BEFORE TRUNCATE ON postings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_change();
