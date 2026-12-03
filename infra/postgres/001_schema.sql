CREATE SCHEMA IF NOT EXISTS commerce;

CREATE TABLE commerce.customers (
  id BIGINT PRIMARY KEY,
  name TEXT NOT NULL,
  region TEXT NOT NULL,
  email TEXT NOT NULL UNIQUE
);
CREATE TABLE commerce.orders (
  id BIGINT PRIMARY KEY,
  customer_id BIGINT NOT NULL REFERENCES commerce.customers(id),
  status TEXT NOT NULL CHECK (status IN ('placed','fulfilled','cancelled','partially_refunded')),
  total_cents BIGINT NOT NULL CHECK (total_cents >= 0)
);
CREATE TABLE commerce.payments (
  id BIGINT PRIMARY KEY,
  order_id BIGINT NOT NULL REFERENCES commerce.orders(id),
  status TEXT NOT NULL CHECK (status IN ('pending','captured','failed')),
  amount_cents BIGINT NOT NULL CHECK (amount_cents >= 0)
);
CREATE TABLE commerce.refunds (
  id BIGINT PRIMARY KEY,
  order_id BIGINT NOT NULL REFERENCES commerce.orders(id),
  status TEXT NOT NULL CHECK (status IN ('pending','completed','failed')),
  amount_cents BIGINT NOT NULL CHECK (amount_cents >= 0)
);

INSERT INTO commerce.customers VALUES
  (1,'Avery Kim','CA','avery@example.test'),
  (2,'River Patel','AZ','river@example.test'),
  (3,'Morgan Lee','NY','morgan@example.test');
INSERT INTO commerce.orders VALUES
  (101,1,'fulfilled',4000), (102,2,'fulfilled',6500), (103,3,'placed',2700);
INSERT INTO commerce.payments VALUES
  (501,101,'captured',4000), (502,102,'captured',6500), (503,103,'pending',2700);
INSERT INTO commerce.refunds VALUES (701,102,'completed',500);
