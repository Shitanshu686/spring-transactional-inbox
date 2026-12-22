--liquibase formatted sql

--changeset notification-service:003-cancelled-orders
CREATE TABLE cancelled_orders (
    order_id     BIGINT      PRIMARY KEY,
    cancelled_at TIMESTAMPTZ NOT NULL
);
