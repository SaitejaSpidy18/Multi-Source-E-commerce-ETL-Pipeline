from fastapi import FastAPI
from pydantic import BaseModel
from typing import List
import uvicorn

app = FastAPI()


class Order(BaseModel):
    order_id: int
    user_id: int
    product_id: int
    order_date: str  # YYYY-MM-DD
    amount: float


# Seed orders (enough for pagination)
ORDERS_DATA = [
    {"order_id": 1, "user_id": 1, "product_id": 1, "order_date": "2026-02-01", "amount": 999.99},
    {"order_id": 2, "user_id": 2, "product_id": 2, "order_date": "2026-02-01", "amount": 29.99},
    {"order_id": 3, "user_id": 3, "product_id": 3, "order_date": "2026-02-02", "amount": 89.99},
    {"order_id": 4, "user_id": 4, "product_id": 4, "order_date": "2026-02-02", "amount": 299.99},
    {"order_id": 5, "user_id": 5, "product_id": 5, "order_date": "2026-02-03", "amount": 149.99},
    {"order_id": 6, "user_id": 6, "product_id": 6, "order_date": "2026-02-03", "amount": 699.99},
    {"order_id": 7, "user_id": 7, "product_id": 7, "order_date": "2026-02-04", "amount": 399.99},
    {"order_id": 8, "user_id": 8, "product_id": 8, "order_date": "2026-02-04", "amount": 19.99},
    {"order_id": 9, "user_id": 9, "product_id": 9, "order_date": "2026-02-05", "amount": 39.99},
    {"order_id": 10, "user_id": 10, "product_id": 10, "order_date": "2026-02-05", "amount": 14.99},
]


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.get("/orders", response_model=List[Order])
async def get_orders(page: int = 1, page_size: int = 3):
    """
    Paginated orders endpoint.
    - Returns [] when page is out of bounds (required by spec).
    """
    start = (page - 1) * page_size
    end = start + page_size
    return ORDERS_DATA[start:end]


if __name__ == "__main__":
    uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=False)
