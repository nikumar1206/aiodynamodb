---
name: aiodynamodb
description: Build, review, or test Python code that uses the aiodynamodb library for async DynamoDB access with Pydantic models. Use for table and key definitions, CRUD, queries and pagination, expressions, batching, transactions, or mocked tests in aiodynamodb applications.
license: MIT
---

# aiodynamodb

aiodynamodb requires Python 3.12 or newer. Check the installed aiodynamodb version and the project's existing models before choosing an API. Use the public `DynamoDB` client and pass models and Python values to it. The client handles DynamoDB attribute serialization.

## Model and client

- Map each model with `@table("table_name")` and inherit from `DynamoModel`. Annotate exactly one field with `HashKey[T]` and add `RangeKey[T]` when the table has a sort key. Match the deployed table's key names and types.
- Reuse a client within an async context via `async with DynamoDB(...) as db`. In applications that own the client lifecycle explicitly, call `await db.close()` at shutdown. Pass `region_name` or `endpoint_url` when the environment requires them. Table creation is a separate operation from client initialization.
- Call `await db.put(item)` to insert or replace a model. For a single read, use `await db.get(Model, hash_key=..., range_key=...)` and handle `None` for a missing item. Use `update` for field-level changes.

## Runnable example

Install `aiodynamodb[testing]` for this example. It uses an in-memory DynamoDB emulator.

```python
import asyncio

from boto3.dynamodb.conditions import Key

from aiodynamodb import DynamoModel, HashKey, RangeKey, UpdateAttr, table
from aiodynamodb.testing import mock_dynamodb


@table("orders")
class Order(DynamoModel):
    account_id: HashKey[str]
    order_id: RangeKey[str]
    status: str


async def main() -> None:
    async with mock_dynamodb(Order) as db:
        await db.put(Order(account_id="a1", order_id="o1", status="pending"))
        updated = await db.update(
            Order,
            hash_key="a1",
            range_key="o1",
            update_expression=[UpdateAttr("status").set("paid")],
            return_values="ALL_NEW",
        )
        assert updated is not None and updated.status == "paid"

        async for page in db.query(Order, key_condition_expression=Key("account_id").eq("a1")):
            for order in page.items:
                print(order.order_id, order.status)


if __name__ == "__main__":
    asyncio.run(main())
```

## Choose the operation

- Use `Key` from `boto3.dynamodb.conditions` for the partition-key equality and optional sort-key condition in `query`. If querying an index, use its key schema and pass `index_name`. Use `Attr` for filters and conditional writes. A filter is applied after DynamoDB reads a page, so a page can contain zero items and still have a continuation token.
- Consume `query` and `scan` with `async for`. To serve one page, take the first yielded page and return its `last_evaluated_key`. Pass that mapping back as `exclusive_start_key` for the next request with the same query parameters. Preserve the Python value types in the cursor.
- Use `ProjectionAttr` for projections. A projected model can lack required fields that were omitted, so access only selected fields and avoid writing the partial model back with `put`.
- Use `UpdateAttr` for updates. Request `ALL_NEW` for the updated model. Without a return mode, an update normally returns `None`. Use `await db.exceptions()` for the DynamoDB exception namespace when handling conditional failures.
- Use the batch request classes for independent operations and handle unprocessed keys or writes from the result. Use transaction request classes when operations need to succeed or fail together.
- Test through the public API with `mock_dynamodb(*models)`. It creates the supplied tables and closes the client when the context exits. For async pytest fixtures, declare them with `@pytest_asyncio.fixture` and annotate receiving test parameters as `db: DynamoDB`.

## Documentation

- [Model definitions](https://aiodynamodb.com/guides/defining-models/) and [indexes](https://aiodynamodb.com/guides/indexes/)
- [Queries and pagination](https://aiodynamodb.com/guides/query/), [projections](https://aiodynamodb.com/guides/projections/), and [updates](https://aiodynamodb.com/guides/update/)
- [Batch operations](https://aiodynamodb.com/guides/batch/), [transactions](https://aiodynamodb.com/guides/transactions/), and [testing](https://aiodynamodb.com/guides/testing/)
- [Client API](https://aiodynamodb.com/api-reference/client/)
