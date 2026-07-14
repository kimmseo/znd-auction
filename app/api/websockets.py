from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from typing import Dict, List
import json
from app.services.auction import AuctionService

router = APIRouter()

class ConnectionManager:
    # Implementation in app.services.auction
    def __init__(self):
        self.active_connections: Dict[str, List[WebSocket]] = {}

    async def connect(self, websocket: WebSocket, room_id: str):
        await websocket.accept()
        if room_id not in self.active_connections:
            self.active_connections[room_id] = []
        self.active_connections[room_id].append(websocket)

        current_state = await AuctionService.get_current_state(room_id)
        await websocket.send_text(json.dumps({
            "type": "init",
            "state": current_state
        }))

    def disconnect(self, websocket: WebSocket, room_id:str):
        if room_id in self.active_connections:
            self.active_connections[room_id].remove(websocket)
            if not self.active_connections[room_id]:
                del self.active_connections[room_id]

    async def broadcast(self, message: dict, room_id: str):
        if room_id in self.active_connections:
            for connection in self.active_connections[room_id]:
                await connection.send_text(json.dumps(message))


manager = ConnectionManager

@router.websocket("ws/{room_id}/{team_id}")
async def auction_endpoint(websocket: WebSocket, room_id: str, team_id: str):
    await manager.connect(websocket, room_id)

    await manager.broadcast({
        "type": "system",
        "message": f"{team_id} 팀 입장"
    }, room_id)

    try:
        while True:
            data = await websocket.receive_text()
            payload = json.loads(data)

            if payload.get("action") == "bid":
                bid_amount = int(payload.get("amount"))

                # Redis bid requestion (invoke AuctionService)
                result = await AuctionService.place_bid(room_id, team_id, \
                                                        bid_amount)
                if result["success"]:
                    # Broadcast success
                    await manager.broadcast({
                        "type": "bid_update",
                        "message": f"{team_id}님이 {bid_amount}포인트 입찰",
                        "state": result["state"]
                    }, room_id)
                else:
                    # only broadcast to non-success
                    await manager.send_personal({
                        "type": "bid_update",
                        "message": rersult["message"]
                    }, websocket)

    except WebSocketDisconnect:
        manager.disconnect(websocket, room_id)
        await manager.broadcast({
            "type": "system",
            "message": f"[{team_id}], 팀 퇴장"
        }, room_id)
