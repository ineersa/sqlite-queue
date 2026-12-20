<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Sqlite;

/**
 * Message metadata and immutable payload bytes share one identity but live in separate tables,
 * so reservation and renewal UPDATEs rewrite only the small metadata row, never payload overflow pages.
 */
final class QueueSql
{
    public const string INSERT_SQL = 'INSERT INTO queue_messages (queue, available_at) VALUES (?, ?)';
    public const string INSERT_PAYLOAD_SQL = 'INSERT INTO queue_payloads (id, body, headers) VALUES (?, ?, ?)';
    /** LEFT JOIN keeps a metadata row without its payload visible, so claim fails closed instead of skipping it. */
    public const string ELIGIBLE_SQL = 'SELECT m.id AS id, p.body AS body, p.headers AS headers, m.available_at AS available_at FROM queue_messages m LEFT JOIN queue_payloads p ON p.id = m.id
                     WHERE m.queue = ? AND m.available_at <= ? AND (m.reserved_until IS NULL OR m.reserved_until <= ?) ORDER BY m.id LIMIT 1';
    public const string RESERVE_SQL = 'UPDATE queue_messages SET reserved_until = ?, reservation_token = ?, owner_id = ?, broker_epoch = ?
                     WHERE id = ? AND queue = ? AND available_at <= ? AND (reserved_until IS NULL OR reserved_until <= ?)';
    public const string DELETE_SQL = 'DELETE FROM queue_messages WHERE id = ? AND reservation_token = ? AND owner_id = ? AND broker_epoch = ? AND reserved_until > ?';
    /** Runs in the settlement transaction only after DELETE_SQL removed the reservation. */
    public const string DELETE_PAYLOAD_SQL = 'DELETE FROM queue_payloads WHERE id = ?';
    public const string KEEPALIVE_SQL = 'UPDATE queue_messages SET reserved_until = max(reserved_until, ?)
                     WHERE id = ? AND reservation_token = ? AND owner_id = ? AND broker_epoch = ? AND reserved_until > ?';
    public const string DIAGNOSE_SQL = 'SELECT owner_id, typeof(owner_id) AS owner_id_type,
                            broker_epoch, typeof(broker_epoch) AS broker_epoch_type,
                            reservation_token, typeof(reservation_token) AS reservation_token_type,
                            reserved_until, typeof(reserved_until) AS reserved_until_type
                     FROM queue_messages WHERE id = ?';
    public const string EARLIEST_SQL = 'SELECT max(available_at, coalesce(reserved_until, available_at)) AS ready_at
                     FROM queue_messages WHERE queue = ?
                     ORDER BY ready_at LIMIT 1';
    public const string PAYLOADS_TABLE_SQL = <<<'SQL'
        CREATE TABLE IF NOT EXISTS queue_payloads (
            id INTEGER PRIMARY KEY,
            body BLOB NOT NULL CHECK (typeof(body) = 'blob'),
            headers BLOB NOT NULL CHECK (typeof(headers) = 'blob')
        )
        SQL;
    /** Contains no string-literal semicolons: schema initialization runs it statement by statement. */
    public const string SCHEMA_SQL = <<<'SQL'
        CREATE TABLE IF NOT EXISTS queue_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            queue TEXT NOT NULL,
            available_at INTEGER NOT NULL CHECK (available_at >= 0),
            reserved_until INTEGER,
            reservation_token TEXT,
            owner_id TEXT,
            broker_epoch TEXT,
            CHECK (
                (reserved_until IS NULL AND reservation_token IS NULL AND owner_id IS NULL AND broker_epoch IS NULL)
                OR (reserved_until IS NOT NULL AND reservation_token IS NOT NULL AND owner_id IS NOT NULL AND broker_epoch IS NOT NULL)
            )
        );
        SQL."\n".self::PAYLOADS_TABLE_SQL.";\n".<<<'SQL'
        CREATE INDEX IF NOT EXISTS queue_messages_order ON queue_messages (queue, id);
        CREATE INDEX IF NOT EXISTS queue_messages_ready ON queue_messages (
            queue,
            max(available_at, coalesce(reserved_until, available_at))
        );
        SQL;
    /** Exact sqlite_master text of the single-table schema used before payloads were split out. */
    public const string LEGACY_TABLE_SQL = <<<'SQL'
        CREATE TABLE queue_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            queue TEXT NOT NULL,
            body BLOB NOT NULL CHECK (typeof(body) = 'blob'),
            headers BLOB NOT NULL CHECK (typeof(headers) = 'blob'),
            available_at INTEGER NOT NULL CHECK (available_at >= 0),
            reserved_until INTEGER,
            reservation_token TEXT,
            owner_id TEXT,
            broker_epoch TEXT,
            CHECK (
                (reserved_until IS NULL AND reservation_token IS NULL AND owner_id IS NULL AND broker_epoch IS NULL)
                OR (reserved_until IS NOT NULL AND reservation_token IS NOT NULL AND owner_id IS NOT NULL AND broker_epoch IS NOT NULL)
            )
        )
        SQL;
    /**
     * Runs statement by statement inside the caller's IMMEDIATE schema transaction, so any failure rolls back every step.
     * Payloads are copied once; only the small metadata is staged in temp tables, because the driver cannot run ALTER TABLE
     * RENAME inside a transaction. Identities and the AUTOINCREMENT high-water mark carry over, including after deletes.
     */
    public const string LEGACY_SPLIT_SQL = self::PAYLOADS_TABLE_SQL.";\n".<<<'SQL'
        INSERT INTO queue_payloads (id, body, headers) SELECT id, body, headers FROM main.queue_messages;
        CREATE TEMP TABLE queue_messages_legacy AS
            SELECT id, queue, available_at, reserved_until, reservation_token, owner_id, broker_epoch FROM main.queue_messages;
        CREATE TEMP TABLE queue_sequence_legacy AS SELECT seq FROM main.sqlite_sequence WHERE name = 'queue_messages';
        DROP TABLE main.queue_messages;
        SQL."\n".self::SCHEMA_SQL."\n".<<<'SQL'
        INSERT INTO main.queue_messages (id, queue, available_at, reserved_until, reservation_token, owner_id, broker_epoch)
            SELECT id, queue, available_at, reserved_until, reservation_token, owner_id, broker_epoch FROM temp.queue_messages_legacy;
        DELETE FROM main.sqlite_sequence WHERE name = 'queue_messages';
        INSERT INTO main.sqlite_sequence (name, seq) SELECT 'queue_messages', seq FROM temp.queue_sequence_legacy;
        DROP TABLE temp.queue_messages_legacy;
        DROP TABLE temp.queue_sequence_legacy;
        SQL;
}
