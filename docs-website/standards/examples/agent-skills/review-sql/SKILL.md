---
name: review-sql
description: Review SQL queries for duplicate rows and incorrect totals. Use when reviewing a SQL query, debugging a join, or checking an aggregate.
license: Apache-2.0
compatibility: Requires an agent with a file-reading tool.
metadata:
  author: example-org
  version: "1.0"
allowed-tools: Read
---

# Review SQL

1. Read the query and identify what one output row represents.
2. Read [the join checklist](references/joins.md) when the query joins tables.
3. Check which rows each filter excludes and what each aggregate counts.
4. Report each issue with the affected expression and a suggested correction.
   If table keys are unknown, state what must be checked before changing SQL.
