from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from collections import deque
import secrets, time, json, hmac, hashlib, asyncio, threading, sqlite3
import redis ,os

app = FastAPI()
import re
_raw = os.environ.get("REDIS_URL", "redis://localhost:6379")
_m = re.search(r"rediss?://\S+", _raw)
_url = _m.group(0).strip('"\'') if _m else "redis://localhost:6379"
if "upstash.io" in _url and _url.startswith("redis://"):
    _url = "rediss://" + _url[len("redis://"):]
r = redis.from_url(_url, decode_responses=True)

riders = {}
orders = {}
offers = []
waitlists = {}  # order_id -> deque of rider_ids, nearest first
idempotency_keys = {}
lock = threading.Lock()

# ---------- Payment DB ----------
db = sqlite3.connect("/tmp/payments.db" if os.environ.get("VERCEL") else "payments.db", check_same_thread=False)
db.execute("""CREATE TABLE IF NOT EXISTS payments(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT, amount REAL, signature TEXT UNIQUE,
    status TEXT, created_at REAL)""")
db.commit()

class RiderCreate(BaseModel):
    lat: float; lng: float; capacity: int = 2

class OrderCreate(BaseModel):
    rest_lat: float; rest_lng: float
    cust_lat: float; cust_lng: float

def offer_next(order_id):
    """Pop nearest rider from waitlist front, create offer for him only."""
    waitlist = waitlists.get(order_id)
    if not waitlist:
        return None
    rider_id = waitlist.popleft()
    offer = {"offer_id": f"offer-{secrets.token_hex(4)}",
             "order_id": order_id, "rider_id": rider_id}
    offers.append(offer)
    return offer

def build_waitlist(order):
    """Top 5 riders within 3km of pickup, nearest first."""
    nearest = r.geosearch("riders", longitude=order["pickup_lng"],
        latitude=order["pickup_lat"], radius=3, unit="km",
        sort="ASC", count=5)
    available = [rid for rid in nearest
                 if rid in riders and riders[rid]["current_load"] < riders[rid]["capacity"]]
    waitlists[order["id"]] = deque(available)
    return offer_next(order["id"])

@app.get("/")
def hello():
    return {"message": "tomato is live"}

@app.post("/riders")
def create_rider(rider: RiderCreate):
    rider_id = secrets.token_hex(4)
    riders[rider_id] = {"id": rider_id, "capacity": rider.capacity, "current_load": 0, "online": True}
    r.geoadd("riders", (rider.lng, rider.lat, rider_id))
    return {"message": "Rider is created", "rider_id": rider_id}

@app.post("/orders")
def order_create(order: OrderCreate):
    order_id = secrets.token_hex(4)
    orders[order_id] = {"id": order_id, "status": "PLACED", "rider_id": None,
        "pickup_lat": order.rest_lat, "pickup_lng": order.rest_lng,
        "drop_lat": order.cust_lat, "drop_lng": order.cust_lng, "paid": False}
    offer = build_waitlist(orders[order_id])
    return {"message": "order is created", "order_id": order_id,
            "offered_to": offer["rider_id"] if offer else None,
            "waitlist": list(waitlists.get(order_id, []))}

@app.post("/assign/{order_id}")
def assign_order(order_id: str):
    order = orders.get(order_id)
    if not order:
        return {"message": "order not found"}
    if order["status"] != "PLACED":
        return {"message": "already assigned"}
    # direct assign to nearest available rider
    nearest = r.geosearch("riders", longitude=order["pickup_lng"],
        latitude=order["pickup_lat"], radius=3, unit="km",
        sort="ASC", count=5, withdist=True)
    for rider_id, dist in nearest:
        rider = riders.get(rider_id)
        if not rider or rider["current_load"] >= rider["capacity"]:
            continue
        rider["current_load"] += 1
        order["status"] = "ASSIGNED"; order["rider_id"] = rider_id
        waitlists.pop(order_id, None)
        return {"rider_id": rider_id, "distance_km": dist}
    return {"message": "the nearest rider is not found"}

@app.post("/api/orders")
def create_order(order: dict, request: Request):
    key = request.headers.get("Idempotency-key")
    if key and key in idempotency_keys:
        return idempotency_keys[key]
    order_id = secrets.token_hex(4)
    new_order = {"id": order_id, "customer_id": order.get("customer_id"),
        "restaurant_id": order.get("restaurant_id"), "items": order.get("items", []),
        "status": "PLACED", "rider_id": None, "paid": False,
        "pickup_lat": order.get("pickup_lat", 14.4426),
        "pickup_lng": order.get("pickup_lng", 79.9865),
        "drop_lat": order.get("drop_lat", 14.4426),
        "drop_lng": order.get("drop_lng", 79.9865)}
    orders[order_id] = new_order
    offer = build_waitlist(new_order)
    result = {"order_id": order_id, "status": "PLACED",
              "offered_to": offer["rider_id"] if offer else None,
              "waitlist": list(waitlists.get(order_id, []))}
    if key:
        idempotency_keys[key] = result
    return result

@app.get("/api/orders/{order_id}")
def get_order(order_id: str):
    o = orders.get(order_id)
    if not o:
        return {"message": "order not found"}
    return {**o, "waitlist": list(waitlists.get(order_id, []))}

ALLOWED = {"PLACED": ["ASSIGNED", "PAID"], "PAID": ["ASSIGNED"],
           "ASSIGNED": ["PICKED_UP"], "PICKED_UP": ["DELIVERED"], "DELIVERED": []}

@app.post("/api/orders/{order_id}/status")
def update_status(order_id: str, body: dict):
    o = orders.get(order_id)
    if not o:
        return {"message": "order not found"}
    new = body.get("status")
    if new not in ALLOWED.get(o["status"], []):
        return {"message": f"cannot go from {o['status']} to {new}"}
    o["status"] = new
    if new == "DELIVERED" and o["rider_id"] in riders:
        riders[o["rider_id"]]["current_load"] = max(0, riders[o["rider_id"]]["current_load"] - 1)
    return o

@app.post("/api/riders/{rider_id}/location")
def update_location(rider_id: str, body: dict):
    lat, lng = body.get("lat"), body.get("lng")
    if lat is None or lng is None:
        return {"message": "lat and lng required"}
    r.geoadd("riders", (lng, lat, rider_id))
    if rider_id in riders:
        riders[rider_id].update({"lat": lat, "lng": lng, "last_seen": time.time(), "online": True})
    return {"message": "location updated"}

@app.get("/api/riders/{rider_id}/offers")
def get_offers(rider_id: str):
    return {"offers": [o for o in offers if o["rider_id"] == rider_id]}

@app.post("/api/riders/{rider_id}/offers/{offer_id}/accept")
def accept_offer(rider_id: str, offer_id: str):
    with lock:
        for off in offers:
            if off["offer_id"] == offer_id and off["rider_id"] == rider_id:
                o = orders.get(off["order_id"])
                if not o or o["status"] not in ("PLACED", "PAID"):
                    return {"message": "already assigned"}
                o["status"] = "ASSIGNED"; o["rider_id"] = rider_id
                if rider_id in riders:
                    riders[rider_id]["current_load"] += 1
                waitlists.pop(o["id"], None)
                offers[:] = [x for x in offers if x["order_id"] != o["id"]]
                return {"message": "accepted", "order": o}
    return {"message": "offer not found"}

@app.post("/api/riders/{rider_id}/offers/{offer_id}/reject")
def reject_offer(rider_id: str, offer_id: str):
    with lock:
        for off in offers:
            if off["offer_id"] == offer_id and off["rider_id"] == rider_id:
                offers.remove(off)
                next_offer = offer_next(off["order_id"])
                if next_offer:
                    return {"message": "rejected, offered to next rider",
                            "next_rider_id": next_offer["rider_id"],
                            "waitlist": list(waitlists.get(off["order_id"], []))}
                return {"message": "rejected, no rider left in waitlist"}
    return {"message": "offer not found"}

@app.get("/api/orders/{order_id}/track")
async def track_order(order_id: str):
    async def gen():
        last = ""
        while True:
            o = orders.get(order_id)
            if o:
                payload = json.dumps({"status": o["status"], "rider_id": o.get("rider_id"), "eta_mins": 5})
                if payload != last:
                    last = payload
                    yield f"data: {payload}\n\n"
                if o["status"] == "DELIVERED":
                    return
            await asyncio.sleep(1)
    return StreamingResponse(gen(), media_type="text/event-stream")

@app.post("/api/payments/webhook")
async def payment_webhook(request: Request):
    body = await request.body()
    sig = request.headers.get("X-Signature", "")
    try:
        parts = dict(p.split("=", 1) for p in sig.split(","))
        t, v1 = parts.get("t", ""), parts.get("v1", "")
        if abs(time.time() - int(t)) > 300:
            return {"message": "timestamp too old"}
    except Exception:
        return {"message": "invalid signature"}
    expected = hmac.new(b"test_secret_123", f"{t}.{body.decode()}".encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, v1):
        return {"message": "invalid signature"}
    data = json.loads(body)
    try:
        db.execute("INSERT INTO payments(order_id, amount, signature, status, created_at) VALUES(?,?,?,?,?)",
                   (data.get("order_id"), data.get("amount"), v1, "PAID", time.time()))
        db.commit()
    except sqlite3.IntegrityError:
        return {"message": "replayed webhook"}
    o = orders.get(data.get("order_id"))
    if o:
        o["paid"] = True
        if o["status"] == "PLACED":
            o["status"] = "PAID"
    return {"message": "payment verified"}

@app.get("/api/payments/{order_id}")
def get_payment(order_id: str):
    row = db.execute("SELECT order_id, amount, status FROM payments WHERE order_id=?", (order_id,)).fetchone()
    if not row:
        return {"message": "payment not found"}
    return {"order_id": row[0], "amount": row[1], "status": row[2]}

@app.post("/api/eval/actors")
def eval_actors(body: dict):
    orders.clear(); riders.clear(); offers.clear()
    waitlists.clear(); idempotency_keys.clear()
    r.delete("riders")
    near = body.get("near", {"lat": 14.4426, "lng": 79.9865})
    out_riders = []
    for i in range(body.get("riders", 5)):
        rid, tok = secrets.token_hex(4), secrets.token_hex(8)
        lat, lng = near["lat"] + 0.001 * i, near["lng"] + 0.001 * i
        riders[rid] = {"id": rid, "token": tok, "capacity": 2, "current_load": 0,
                       "lat": lat, "lng": lng, "last_seen": time.time(), "online": True}
        r.geoadd("riders", (lng, lat, rid))
        out_riders.append({"id": rid, "token": tok, "capacity": 2})
    out_rest = [{"id": secrets.token_hex(4), "token": secrets.token_hex(8)} for _ in range(body.get("restaurants", 1))]
    out_cust = [{"id": secrets.token_hex(4), "token": secrets.token_hex(8)} for _ in range(body.get("customers", 1))]
    return {"riders": out_riders, "restaurants": out_rest, "customers": out_cust}
