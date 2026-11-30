-- Runs once, when the PostgreSQL Docker volume is first created.
-- All records are synthetic. All orders are completed; no refunds/discounts.
CREATE TABLE customers (
  customer_id integer PRIMARY KEY,
  name text NOT NULL,
  email text NOT NULL,
  signup_date date NOT NULL,
  country text NOT NULL,
  customer_segment text NOT NULL
);
CREATE TABLE products (
  product_id integer PRIMARY KEY,
  name text NOT NULL,
  category text NOT NULL,
  sub_category text NOT NULL,
  cost_price numeric(12,2) NOT NULL,
  list_price numeric(12,2) NOT NULL
);
CREATE TABLE orders (
  order_id integer PRIMARY KEY,
  customer_id integer NOT NULL REFERENCES customers,
  order_date date NOT NULL,
  status text NOT NULL,
  total_amount numeric(12,2) NOT NULL DEFAULT 0,
  region text NOT NULL
);
CREATE TABLE order_items (
  order_id integer NOT NULL REFERENCES orders,
  line_no integer NOT NULL,
  product_id integer NOT NULL REFERENCES products,
  quantity integer NOT NULL,
  unit_price numeric(12,2) NOT NULL,
  line_total numeric(12,2) NOT NULL,
  PRIMARY KEY (order_id, line_no)
);
INSERT INTO customers
SELECT g, 'Customer ' || g, 'learner' || g || '@example.invalid',
       DATE '2023-01-01' + (g % 365),
       (ARRAY['Ghana','India','UK','South Africa'])[1 + g % 4],
       (ARRAY['New','Regular','Premium'])[1 + g % 3]
FROM generate_series(1,10000) AS g;
INSERT INTO products
SELECT g, 'Product ' || g,
       (ARRAY['Electronics','Clothing','Home','Books','Sports'])[1+g%5],
       'General', round((10+g%90)*0.6,2), (10+g%90)::numeric
FROM generate_series(1,500) AS g;
INSERT INTO orders
SELECT g, 1+(g-1)%10000,
       DATE '2024-01-01' + ((g::bigint * 37)%730)::integer,
       'completed', 0,
       (ARRAY['North','South','East','West'])[1+g%4]
FROM generate_series(1,500000) AS g;
INSERT INTO order_items
SELECT o.order_id, j, p.product_id, 1+(o.order_id+j)%3,
       p.list_price, p.list_price*(1+(o.order_id+j)%3)
FROM orders o
CROSS JOIN generate_series(1,2) AS j
JOIN products p
  ON p.product_id=1+((o.order_id::bigint*17+j*31)%500)::integer;
UPDATE orders o
SET total_amount=t.amount
FROM (SELECT order_id, SUM(line_total) AS amount
      FROM order_items GROUP BY order_id) t
WHERE o.order_id=t.order_id;
ANALYZE;
-- Intentionally no orders(customer_id) index before the experiment.
