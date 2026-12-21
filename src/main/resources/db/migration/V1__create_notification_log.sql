-- =====================================================================
-- V1: notification_log
-- Service : Notification service (its own database)
--
-- One row per email. event_id comes from the Kafka event; it is UNIQUE,
-- so if Kafka delivers the same event twice, the second insert fails
-- and no second email is sent.
-- =====================================================================

CREATE TYPE delivery_status AS ENUM ('PENDING', 'SENT', 'FAILED');

CREATE TABLE notification_log (
    id               bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id         uuid        NOT NULL UNIQUE,
    order_number     text        NOT NULL,
    recipient_email  text        NOT NULL,
    status           delivery_status NOT NULL DEFAULT 'PENDING',
    attempts         int         NOT NULL DEFAULT 0,
    last_error       text        NULL,
    sent_at          timestamptz NULL,
    created_at       timestamptz NOT NULL DEFAULT now()
);
