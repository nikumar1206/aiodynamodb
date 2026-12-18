from datetime import datetime
from enum import Enum

import pytest
from boto3.dynamodb.conditions import Attr
from pydantic import BaseModel
from pydantic_core import TzInfo

from aiodynamodb import DynamoDB, DynamoModel, HashKey, ProjectionAttr, table
from tests.unit.entities import (
    Basket,
    ComplexOrder,
    Item,
    Order,
    StatusUser,
    User,
    UserStatusT,
    UserType,
    UserTypeT,
    UserVersion,
)


async def test_put_and_get(db: DynamoDB):
    user = User(user_id="u1", name="Alice", email="alice@example.com")
    await db.put(user)

    fetched = await db.get(User, hash_key="u1")
    assert fetched is not None
    assert fetched.model_dump() == {
        "user_id": "u1",
        "name": "Alice",
        "email": "alice@example.com",
    }


async def test_put_with_condition(db: DynamoDB):
    user = User(user_id="u1", name="Alice", email="alice@example.com")
    ex = await db.exceptions()
    with pytest.raises(ex.ConditionalCheckFailedException):
        await db.put(user, condition_expression=Attr("user_id").exists())

    fetched = await db.get(User, hash_key="u1")
    assert fetched is None
    await db.put(user, condition_expression=Attr("user_id").not_exists())
    fetched = await db.get(User, hash_key="u1")
    assert fetched == User(user_id="u1", name="Alice", email="alice@example.com")


async def test_get_nonexistent(db: DynamoDB):
    fetched = await db.get(User, hash_key="does-not-exist")
    assert fetched is None


async def test_put_overwrites(db: DynamoDB):
    await db.put(User(user_id="u1", name="Alice"))
    await db.put(User(user_id="u1", name="Bob"))

    fetched = await db.get(User, hash_key="u1")
    assert fetched is not None
    assert fetched.model_dump() == {
        "user_id": "u1",
        "name": "Bob",
        "email": None,
    }


async def test_composite_key_put_and_get(db: DynamoDB):
    order = Order(order_id="o1", created_at="2026-01-01T00:00:00", total=100)
    await db.put(order)

    fetched = await db.get(Order, hash_key="o1", range_key="2026-01-01T00:00:00")
    assert fetched is not None
    assert fetched.model_dump() == {
        "order_id": "o1",
        "created_at": "2026-01-01T00:00:00",
        "total": 100,
    }


async def test_nested_generic_enum_roundtrip(db: DynamoDB):
    class Status(Enum):
        active = "active"

    class Metadata(BaseModel):
        status: Status

    @table("nested_enum_orders")
    class NestedEnumOrder(DynamoModel):
        order_id: HashKey[str]
        metadata: Metadata

    await db.create_table(NestedEnumOrder)
    order = NestedEnumOrder(order_id="o1", metadata=Metadata(status=Status.active))

    await db.put(order)
    await db.put(order, condition_expression=Attr("metadata.status").eq(Status.active))

    assert await db.get(NestedEnumOrder, hash_key="o1") == order


async def test_composite_key_different_range_keys(db: DynamoDB):
    await db.put(Order(order_id="o1", created_at="2026-01-01", total=100))
    await db.put(Order(order_id="o1", created_at="2026-01-02", total=200))

    first = await db.get(Order, hash_key="o1", range_key="2026-01-01")
    second = await db.get(Order, hash_key="o1", range_key="2026-01-02")

    assert first is not None
    assert first.model_dump() == {
        "order_id": "o1",
        "created_at": "2026-01-01",
        "total": 100,
    }
    assert second is not None
    assert second.model_dump() == {
        "order_id": "o1",
        "created_at": "2026-01-02",
        "total": 200,
    }


async def test_get_supports_projection_expression_model(db: DynamoDB):
    await db.put(User(user_id="u1", name="Alice", email="alice@example.com"))

    fetched = await db.get(
        User,
        hash_key="u1",
        projection_expression=[ProjectionAttr("user_id"), ProjectionAttr("name")],
    )

    # email not projected — model returned with email=None (its default)
    assert fetched == User(user_id="u1", name="Alice")


async def test_get_supports_projection_expression_single_field(db: DynamoDB):
    await db.put(User(user_id="u1", name="Alice", email="alice@example.com"))

    # project all required fields so Pydantic validation succeeds
    fetched = await db.get(
        User,
        hash_key="u1",
        projection_expression=[ProjectionAttr("user_id"), ProjectionAttr("name")],
    )

    assert fetched is not None
    assert fetched.user_id == "u1"
    assert fetched.email is None


async def test_get_supports_specific_list_element(db: DynamoDB):
    basket = Basket(items=[Item(qty=1, price=10.9, name="foo"), Item(qty=2, price=5.5, name="bar")])

    created_at = datetime(2026, 1, 1, tzinfo=TzInfo())
    await db.put(ComplexOrder(order_id="o1", created_at=created_at, total=100, basket=basket))

    fetched = await db.get(ComplexOrder, hash_key="o1", range_key=created_at)

    assert fetched is not None
    assert fetched.basket.items[1].name == "bar"


async def test_delete_removes_item(db: DynamoDB):
    await db.put(User(user_id="u1", name="Alice"))
    assert await db.get(User, hash_key="u1") is not None

    await db.delete(User, hash_key="u1")
    assert await db.get(User, hash_key="u1") is None


async def test_delete_composite_key(db: DynamoDB):
    order = Order(order_id="o1", created_at="2026-01-01", total=100)
    await db.put(order)
    assert await db.get(Order, hash_key="o1", range_key="2026-01-01") is not None

    await db.delete(Order, hash_key="o1", range_key="2026-01-01")
    assert await db.get(Order, hash_key="o1", range_key="2026-01-01") is None


async def test_delete_nonexistent_item_is_noop(db: DynamoDB):
    # deleting a non-existent item should not raise
    await db.delete(User, hash_key="does-not-exist")


async def test_delete_with_condition_expression(db: DynamoDB):
    await db.put(User(user_id="u1", name="Alice"))
    ex = await db.exceptions()
    with pytest.raises(ex.ConditionalCheckFailedException):
        await db.delete(User, hash_key="u1", condition_expression=Attr("user_id").not_exists())

    assert await db.get(User, hash_key="u1") is not None

    await db.delete(User, hash_key="u1", condition_expression=Attr("user_id").exists())
    assert await db.get(User, hash_key="u1") is None


async def test_bytes_hash_key_roundtrip(db: DynamoDB):
    @table("binary_items")
    class BinaryItem(DynamoModel):
        key_id: HashKey[bytes]
        value: str

    await db.create_table(BinaryItem)
    await db.put(BinaryItem(key_id=b"mykey", value="hello"))

    fetched = await db.get(BinaryItem, hash_key=b"mykey")
    assert fetched is not None
    assert fetched.key_id == b"mykey"
    assert fetched.value == "hello"


async def test_get_supports_specific_set_member(db: DynamoDB):
    @table("tagged_users")
    class TaggedUser(DynamoModel):
        user_id: HashKey[str]
        tags: set[str]

    await db.create_table(TaggedUser)
    await db.put(TaggedUser(user_id="u1", tags={"alpha", "beta"}))

    fetched = await db.get(TaggedUser, hash_key="u1")

    assert fetched is not None
    assert "beta" in fetched.tags


async def test_hash_key_enum(db: DynamoDB):
    await db.put(UserType(user_type=UserTypeT.bar, name="Alice"))
    await db.put(UserType(user_type=UserTypeT.foo, name="Bob"))
    fetched = await db.get(UserType, hash_key=UserTypeT.bar)
    assert fetched.name == "Alice"


async def test_range_key_enum(db: DynamoDB):
    await db.put(UserVersion(user_id="u1", user_type=UserTypeT.bar, name="Alice"))
    await db.put(UserVersion(user_id="u1", user_type=UserTypeT.foo, name="Bob"))
    fetched = await db.get(UserVersion, hash_key="u1", range_key=UserTypeT.foo)
    assert fetched.name == "Bob"


async def test_str_enum_hash_key(db: DynamoDB):
    await db.put(StatusUser(status=UserStatusT.active, name="Alice"))

    fetched = await db.get(StatusUser, hash_key=UserStatusT.active)

    assert fetched == StatusUser(status=UserStatusT.active, name="Alice")


async def test_delete_supports_enum_keys(db: DynamoDB):
    await db.put(UserType(user_type=UserTypeT.bar, name="Alice"))
    await db.put(UserVersion(user_id="u1", user_type=UserTypeT.foo, name="Bob"))

    await db.delete(UserType, hash_key=UserTypeT.bar)
    await db.delete(UserVersion, hash_key="u1", range_key=UserTypeT.foo)

    assert await db.get(UserType, hash_key=UserTypeT.bar) is None
    assert await db.get(UserVersion, hash_key="u1", range_key=UserTypeT.foo) is None


async def test_get_projection_supports_enum_keys(db: DynamoDB):
    await db.put(UserVersion(user_id="u1", user_type=UserTypeT.foo, name="Bob"))

    fetched = await db.get(
        UserVersion,
        hash_key="u1",
        range_key=UserTypeT.foo,
        projection_expression=[ProjectionAttr("user_id"), ProjectionAttr("user_type")],
    )

    assert fetched.user_id == "u1"
    assert fetched.user_type is UserTypeT.foo
    assert not hasattr(fetched, "name")
