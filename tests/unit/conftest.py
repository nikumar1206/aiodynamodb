from collections.abc import AsyncGenerator

import pytest_asyncio

from aiodynamodb import DynamoDB
from aiodynamodb.testing import mock_dynamodb
from tests.unit.entities import ComplexOrder, Order, StatusUser, User, UserType, UserVersion


@pytest_asyncio.fixture
async def db() -> AsyncGenerator[DynamoDB, None]:
    async with mock_dynamodb(User, Order, ComplexOrder, UserType, UserVersion, StatusUser) as client:
        yield client
