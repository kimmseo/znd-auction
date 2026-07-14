import redis.asyncio as redis
from app.core.config import settings
import json

redis_client = redis.from_url(settings.REDIS_URL, decode_responses=True)

class AuctionServices:
    @staticmethod
    async def place_bid(room_id: str, team_id: str, bid_amount: int):
        """
        Redis pipeline(WATCH) for atomic transaction
        If multiple transactions occur at the same time,
        only the first successful transaction is handled
        """
        key = f"auction:{room_id}:state"

        async with redis_client.pipeline(transaction=True) as pipe:
            try:
                # Observe auction state
                await pipe.watch(key)

                # Request acution data
                data = await pipe.get(key)
                state = json.loads(data) if data else {"highest_bid": 0, "highest_bidder": None}

                current_highest = state["highest_bid"]

                # Check condition
                if bid_amount < current_highest + 5:
                    return {"success": False, "message": "Bid too low"}

                # Ready renew state
                new_state = {
                    "highest_bid": bid_amount,
                    "highest_bidder": team_id
                }

                # Perform transaction
                pipe.multi()
                pipe.set(key, json.dumps(new_state))
                await pipe.execute()

                return {"success": True, "state": new_state}

            except redis.WatchError:
                # race condition error
                return {"success": False, "message": "Conflict detected, \
                        please try again"}

    @staticmethod
    async def get_current_state(room_id: str):
        key = f"auction:{room_id}:state"
        data = await redis_client.get(key)
        return json.loads(data) if data else {"highest_bid": 0, \
                                              "highest_bidder": None}
