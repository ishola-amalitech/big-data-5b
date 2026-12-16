"""Supported shopper CSV fields and business labels."""

from typing import TypedDict


class CatalogueProduct(TypedDict):
    product_id: int
    name: str
    category: str
    price: float


class FeedCatalogue(TypedDict):
    cohort: str
    products: list[CatalogueProduct]


BASE_HEADER = (
    "event_id", "event_time", "session_id", "customer_id", "product_id",
    "category", "event_type", "quantity", "unit_price", "currency", "device", "city",
)
EXPERIMENT_HEADER = BASE_HEADER + ("ab_variant",)
EVENT_TYPES = {
    "view": "view", "page_view": "view", "product_view": "view",
    "add_to_cart": "add_to_cart", "cart_add": "add_to_cart", "addtocart": "add_to_cart",
    "purchase": "purchase", "checkout": "purchase",
}
CATEGORY_ALIASES = {
    "phones and accessories": "Phones and Accessories",
    "phones & accessories": "Phones and Accessories",
    "appliances": "Appliances", "fashion": "Fashion", "groceries": "Groceries",
}
