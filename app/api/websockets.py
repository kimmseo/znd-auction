import asyncio
import time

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

async def check_auction_end(room_id: str, expected_deadline: float):
    wait_time = expected_deadline - time.time()
    if wait_time > 0:
        await asyncio.sleep(wait_time)

    result = await AuctionService.resolve_auction(room_id, expected_deadline)

    # Only proceed if end is resolved
    if result and result.get("status") == "resolved":
        # Broadcast results
        await manager.broadcast({
            "type": "auction_end",
            "message": result["message"]
        }, room_id)

        await asyncio.sleep(3)

        # Initiate next player method
        next_result = await AuctionService.start_next_player(room_id)

        if next_result["status"] == "finished":
            # If auction ended
            await manager.broadcast({
                "type": "auction_finished",
                "message": "축하합니다! 모든 선수의 경매가 성공적으로 종료되었습니다."
            }, room_id)
        else:
            # Broadcast next player auction
            player_name = next_result["player_info"].get("name", \
                                                         next_result["state"]["current_player"])
            retry_count = next_result["player_info"].get("retry_count", 0)

            notice_msg = f"다음 경매 대상은 [{player_name}] 선수입니다!"
            if retry_count > 0:
                notice_msg += f" (유찰 {retry_count}회차 재경매)"

            await manager.broadcast({
                "type": "next_player",
                "message": notice_msg,
                "state": next_result["state"],
                "player_info": next_result["player_info"]
            }, room_id)

    if result and result.get("status") == "resolved":
        await manager.broadcast({"type": "auction_end", "message": result["message"]}, room_id)
        await asyncio.sleep(3)

        # prevent infinite loop
        while True:
            next_result = await AuctionService.start_next_player(room_id)

            if next_result["status"] == "finished":
                await manager.broadcast({
                    "type": "auction_finished",
                    "message": "축하합니다! 모든 선수의 경매가 종료되었습니다."
                }, room_id)
                break

            elif next_result["status"] == "auto_assigned":
                # auto join broadcast
                await manager.broadcast({
                    "type": "system",
                    "message": next_result["message"]
                }, room_id)

                await asyncio.sleep(3)
                continue

            elif next_result["status"] == "started":
                # normal auction resume
                player_name = next_result["player_info"].get("name", \
                                                             next_result["state"]["current_player"])
                await manager.broadcast({
                    "type": "next_player",
                    "message": f"다음 경매 대상은 [{player_name}] 선수입니다!",
                    "state": next_result["state"],
                    "player_info": next_result["player_info"]
                }, room_id)
                break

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
                    new_state = result["state"]

                    # Broadcast success
                    await manager.broadcast({
                        "type": "bid_update",
                        "message": f"{team_id}님이 {bid_amount}포인트 입찰",
                        "state": new_state
                    }, room_id)

                    # queue 10s task to background
                    asyncio.create_task(check_auction_end(room_id, \
                                                          new_state["timer_ends_at"]))
                else:
                    # only broadcast to non-success
                    await manager.send_personal({
                        "type": "bid_update",
                        "message": result["message"]
                    }, websocket)

    except WebSocketDisconnect:
        manager.disconnect(websocket, room_id)
        await manager.broadcast({
            "type": "system",
            "message": f"[{team_id}], 팀 퇴장"
        }, room_id)
