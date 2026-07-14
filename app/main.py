from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from typing import Dict, List
import json

# Router
from app.api.websockets import router as websocket_router

# Init auction methods
from pydantic import BaseModel
from app.services.auction import AuctionService

class AuctionSetup(BaseModel):
    room_id: str
    teams: List[str]
    players: List[dict] # [{"id": "p1", "name": "etc", "group": "ADC"}, ...]

app = FastAPI()

# Update router
app.include_router(websocket_router)

@app.get("/")
async def root():
    return {"message": "Auction server running"}

# Mangaer class for websocket connection
class ConnectionManager:
    def __init__(self):
        # rood_id = key, connected websocket object list = value
        self.active_connections: Dict[str, List[WebSocket]] = {}

        # per room state
        self.auction_states: Dict[str, dict] = {}

    async def connect(self, websocket: WebSocket, room_id: str):
        await websocket.accept()
        if room_id not in self.active_connections:
            self.active_connections[room_id] = []
            # initialise for first connections
            self.auction_states[room_id] = {
                "highest_bid": 0,
                "highest_bidder": None,
                "current_player": "temp_player" # placeholder
            }
        self.active_connections[room_id].append(websocket)

        # Send current room auction state when connected
        await self.send_personal_message(
            {"type": "init", "state": self.auction_states[room_id]}, websocket
        )

    def disconnect(self, websocket: WebSocket, room_id: str):
        if room_id in self.active_connections:
            self.active_connections[room_id].remove(websocket)
            if not self.active_connections[room_id]:
                del self.active_connections[room_id]

    async def send_personal_message(self, message: dict, websocket: WebSocket):
        await websocket.send_text(json.dumps(message))

    async def broadcast(self, message: dict, room_id: str):
        if room_id in self.active_connections:
            for connection in self.active_connections[room_id]:
                await connection.send_text(json.dumps(message))
    async def process_bid(self, room_id: str, team_id: str, bid_amount: int):
        state = self.auction_states[room_id]
        current_highest = state["highest_bid"]

        # rule 4
        if bid_amount >= current_highest + 5:
            state["highest_bid"] = bid_amount
            state["highest_bidder"] = team_id

            # success
            await self.broadcast({
                "type": "bid_update",
                "message": f"{team_id}님이 {bid_amount}포인트 입찰!",
                "state": state
            }, room_id)
        else:
            # failure
            # can use broadcast here
            pass

manager = ConnectionManager()


# Websocket endpoint
# ws://{server_address}/ws/{room_name}/{team_id}
@app.websocket("/ws/{room_id}/{team_id}")
async def auction_endpoint(websocket: WebSocket, room_id: str, team_id: str):
    await manager.connect(websocket, room_id)

    # Broadcast when someone connects
    await manager.broadcast({
        "type": "system",
        "message": f"[{team_id}] 팀이 경매장에 입장했습니다"
    }, room_id)

    try:
        while True:
            # wait for message from client
            data = await websocket.receive_text()
            payload = json.loads(data)

            if payload.get("action") == "bid":
                bid_amount = payload.get("amount")
                await manager.process_bid(room_id, team_id, int(bid_amount))

    except WebSocketDisconnect:
        manager.disconnect(websocket, room_id)
        await manager.broadcast({
            "type": "system",
            "message": f"[{team_id}] 팀이 퇴장했습니다."
        }, room_id)

@app.post("/api/auction/start")
async def start_auction(setup_data: AuctionSetup):
    # Init settings
    result = await AuctionService.initialize_auction(
        room_id=setup_data.room_id,
        players=setup_data.players,
        teams=setup_data.teams
    )

    # Get first player
    first_player_result = await AuctionService.start_next_player(room_id=setup_data.room_id)

    return {
        "message": result["message"],
        "first_player": first_player_result
    }
