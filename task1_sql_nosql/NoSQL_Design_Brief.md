# Task 1B – NoSQL Design Brief: Product Events in MongoDB

**Scenario (Lab 1B):** An online shop stores 500 products and a growing stream of user events (view, click, add-to-cart, purchase). The main reads are monthly "top products by revenue" reports per category, and filtered event lookups by category and event type.

## 1. Document structure and access pattern

I use a **combination** of embedding and referencing, chosen around how the data is read and how it grows.

- **`products`** embeds data that is small, bounded and read together with the product: `ratings {average, count}`, `supplier {name}` and a short `tags` array. A product page needs these in one read, and none of them grows without limit.
- **`user_events`** is a separate collection. Each event *references* its product through `product_sku`. It also carries a deliberate copy of `category` and a `metadata.price_at_event` snapshot. The snapshot matters because revenue must use the price the customer actually paid, not today's catalogue price. The category copy lets the main report filter with `$match` on the events alone, before any `$lookup`.

```json
{ "event_id": "E00042", "user_id": "U0381", "event_type": "purchase",
  "product_sku": "P0137", "category": "Electronics",
  "timestamp": "2024-03-14T10:22:05Z", "device": "mobile",
  "metadata": { "price_at_event": 57, "quantity": 2, "discount_applied": 0 } }
```

**Rejected alternative:** embedding every event inside its product document. Events are unbounded, so popular products would head towards MongoDB's 16 MB document limit. Every click would also rewrite a hot document (MongoDB, 2024). A compound index `{category: 1, event_type: 1}` supports the filtered lookups.

## 2. MongoDB versus a relational database

In PostgreSQL the same model would need `products`, `suppliers`, `product_tags` and `events` tables. The revenue report would then join events to products. A relational database also enforces foreign keys, so an event could never point at a missing SKU. MongoDB does not enforce `product_sku`, which means the application has to check it, for example by confirming in the pipeline that every SKU resolves to exactly one product. In return, MongoDB lets event `metadata` differ by event type without schema migrations, and serves a whole product in one read. For a high-volume, append-only event stream I think that trade is worth it. For orders and payments, where integrity matters most, I would keep the relational model used in Task 1A.

## 3. Relevance of the CAP theorem

CAP says that during a network partition a distributed system must choose between consistency and availability (Brewer, 2000; Gilbert and Lynch, 2002). A MongoDB replica set leans towards consistency. Only the primary accepts writes, and with `writeConcern: "majority"` a write is confirmed only once most nodes hold it. Writes pause briefly while a new primary is elected. MongoDB lets this choice be tuned per operation. I would use majority writes for **purchase** events because they feed revenue. For **view** and **click** events I would accept `w: 1` and secondary reads, because losing a handful of clicks barely affects the report (Kleppmann, 2017).

*Word count (body, excluding code, headings and references): ≈ 390*

## References

Brewer, E. (2000) 'Towards robust distributed systems', *Proceedings of the 19th ACM Symposium on Principles of Distributed Computing (PODC)*, Portland, 16–19 July.

Gilbert, S. and Lynch, N. (2002) 'Brewer's conjecture and the feasibility of consistent, available, partition-tolerant web services', *ACM SIGACT News*, 33(2), pp. 51–59.

Kleppmann, M. (2017) *Designing Data-Intensive Applications*. Sebastopol, CA: O'Reilly Media.

MongoDB (2024) *Data Modeling: Embedded Data versus References*. Available at: https://www.mongodb.com/docs/manual/data-modeling/concepts/embedding-vs-references/ (Accessed: 1 December 2026).
