# Tomato Backend

Food delivery backend built with FastAPI. Rider location and nearest-rider search use Redis, payments are stored in SQLite, everything else is in-memory.

## Features

- Rider creation and live location update
- Nearest rider search using Redis geosearch
- Waitlist queue: top 5 riders within 3 km, offer goes one by one by distance
- Offer accept / reject, reject automatically offers to next rider in queue
- Order status flow: `PLACED -> PAID -> ASSIGNED -> PICKED_UP -> DELIVERED`
- Idempotency key support on order creation
- Payment webhook with HMAC signature verification and replay protection
- Live order tracking using Server-Sent Events (SSE)

## Tech Stack

- Python
- FastAPI + Uvicorn
- Redis (location only)
- SQLite (payments only)


## Setup

Clone the repo:

    https://github.com/k0962325gmailcom-jpg/tomato-live



## Run

    python -m uvicorn main:app --reload

Server starts at:

    http://localhost:8000
API docs
http://localhost:8000/docs
