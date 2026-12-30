CREATE TABLE products (id int PRIMARY KEY, name text, price int);

CREATE PUBLICATION cdc_pub FOR TABLE products;

CREATE TABLE dlq (
    id bigserial PRIMARY KEY,
    key text NOT NULL,
    version text NOT NULL,
    op text NOT NULL,
    data jsonb,
    error text,
    UNIQUE (key, version)
);