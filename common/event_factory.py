import random
from datetime import datetime, timezone
from uuid import uuid4


EVENT_TYPES = ["login", "logout", "page_view", "add_to_cart", "purchase"]
PAGES = ["/", "/search", "/product", "/cart", "/checkout", "/account"]
DEVICES = ["mobile", "desktop", "tablet"]


def build_user_event() -> dict:
    event_type = random.choice(EVENT_TYPES)

    return {
        "event_id": str(uuid4()),
        "user_id": random.randint(100, 999),
        "event_type": event_type,
        "page": random.choice(PAGES),
        "device": random.choice(DEVICES),
        "ip_address": f"192.168.1.{random.randint(2, 254)}",
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "amount": round(random.uniform(9.99, 299.99), 2)
        if event_type == "purchase"
        else 0.0,
    }
