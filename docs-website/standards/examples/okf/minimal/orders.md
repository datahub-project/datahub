---
type: Table
description: One row per completed order.
sources:
  - id: order-contract
    resource: https://example.com/contracts/orders
    title: Orders data contract
generated:
  by: docs-agent/1.0
  at: "2026-12-07T09:00:00Z"
verified:
  - by: "human:jane.doe"
    at: "2026-12-07T11:00:00Z"
stale_after: "2027-01-07T00:00:00Z"
---

# Orders

`order_id` is unique. Cancelled orders are excluded.[^order-contract]

[^order-contract]: Orders data contract.
