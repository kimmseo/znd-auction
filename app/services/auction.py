import redis.asyncio as redis
from app.core.config import settings
import json
import time
import random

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
                state = json.loads(data) if data else {"highest_bid": 0, \
                                                       "highest_bidder": None}

                current_highest = state["highest_bid"]

                # Check condition
                if bid_amount < current_highest + 5:
                    return {"success": False, "message": "최소 입찰가를 맞춰주세요"}

                deadline = time.time() + 10.0

                # Ready renew state
                new_state = {
                    "highest_bid": bid_amount,
                    "highest_bidder": team_id,
                    "timer_ends_at": deadline # timestamp
                }

                # Perform transaction
                pipe.multi()
                pipe.set(key, json.dumps(new_state))
                await pipe.execute()

                return {"success": True, "state": new_state}

            except redis.WatchError:
                # race condition error
                return {"success": False, "message": "동시 입찰 충돌, \
                        다시 시도해주세요."}

    @staticmethod
    async def get_current_state(room_id: str):
        key = f"auction:{room_id}:state"
        data = await redis_client.get(key)
        #return json.loads(data) if data else {"highest_bid": 0, \
        #                                      "highest_bidder": None}
        return json.loads(data) if data else {}


    @staticmethod
    async def resolve_auction(room_id: str, expected_deadline: float):
        state_key = f"auction:{room_id}:state"

        # check current state
        state = await AuctionServices.get_current_state(room_id)
        if not state or state.get("timer_ends_at") != expected_deadline:
            # if someone joins auction, ignore and end
            return {"status": "ignored"}

        current_player = state.get("current_player")
        bidder = state.get("highest_bidder")
        bid = state.get("highest_bid", 0)

        # get player data (check for retry_count)
        players_key = f"auction:{room_id}:players"
        player_data_str = await redis_client.hget(players_key, current_player)
        player_data = json.loads(player_data_str) if player_data_str \
                                                  else {"retry_count" : 0}

        result_msg = ""

        # check failure condition (no bid or bid amount = 0)
        if bidder is None or bid == 0:
            retry_count = player_data.get("retry_count", 0)

            if retry_count < 2:
                # rule 4, 7
                # if no bid, push to back
                # all no bid players will be re-bidded
                player_data["retry_count"] = retry_count + 1
                await redis_client.hset(players_key, current_player, \
                                        json.dumps(player_data))
                queue_key = f"auction:{room_id}:queue"
                # push to back
                await redis_client.rpush(queue_key, current_player)
                result_msg = f"{current_player} 선수가 유찰되었습니다. \
                               유찰 {player_data['retry_count']}회 - 대기열 맨 뒤로 이동"
            else:
                # rule 7
                # 2 no bid = random assignment
                # TODO: query DB to check for teams that have points/space
                available_teams = ["Team_A", "Team_B", "Team_C"]
                random_team = random.choice(available_teams)
                # !!!!!!!!! PLACEHOLDER TODO TODO TODO

                result_msg = f"{current_player} 선수가 2회 유찰되어 [{random_team}] \
                               팀에 무작위 배정되었습니다!"
                # TODO: random_team player list add player method
        else:
            # bid success
            result_msg = f"{current_player} 선수가 [{bidder}] 팀에 {bid}포인트로 \
            낙찰되었습니다."
            # TODO: add player to team list method

        # init current auction state
        await redis_client.delete(state_key)

        return{
            "status": "resolved",
            "message": result_msg,
            "next_action": "load_next_player"
        }

    @staticmethod
    async def start_next_player(room_id: str):
        """Pop next player from queue"""
        queue_key = f"auction:{room_id}:queue"
        state_key = f"auction:{room_id}:state"
        players_key = f"auction:{room_id}:players"

        # LPOP first player
        next_player_id = await redis_client.lpop(queue_key)

        if not next_player_id:
            return {"status": "finished", "message": "모든 선수의 경매가 종료되었습니다!"}

        # Get next player info
        player_data_str = await redis_client.hget(players_key, next_player_id)
        player_info = json.loads(player_data_str) if player_data_str else {}

        # Init new auction state
        # Set timer_ends_at to None until first bid
        new_state = {
            "current_player": next_player_id,
            "highest_bid": 0,
            "highest_bidder": None,
            "timer_ends_at": None
        }

        await redis_client.set(state_key, json.dumps(new_state))

        return {
            "status": "started",
            "state": new_state,
            "player_info": player_info
        }

    @classmethod
    async def check_auto_assign(cls, room_id: str, group: str):
        """Check if a certain position is empty"""
        teams_key = f"auction:{room_id}:teams"
        teams_data = await redis_client.hgetall(teams_key)

        teams_needing_group = []
        for team_id, team_info_str in teams_data.items():
            team_info = json.loads(team_info_str)
            acquired = team_info.get("acquired_players", {})
            # found a team with no player with a certain position (group)
            if group not in acquired or acquired[group] is None:
                teams_needing_group.append(team_id)

        # If only 1 team is left, return that team else None
        if len(teams_needing_group) == 1:
            return teams_needing_group[0]
        return None

    @classmethod
    async def start_next_player(cls, room_id: str):
        queue_key = f"auction:{room_id}:queue"
        state_key = f"auction:{room_id}:state"
        players_key = f"auction:{room_id}:players"

        next_player_id = await redis_client.lpop(queue_key)

        if not next_player_id:
            return {"status": "finished", "message": "모든 선수의 경매가 종료되었습니다!"}

        player_data_str = await redis_client.hget(players_key, next_player_id)
        player_info = json.loads(player_data_str) if player_data_str else {}
        group = player_info.get("group") # 예: "Jungle", "Mid" 등

        # Rule 5 - check for auto join
        auto_assign_team = await cls.check_auto_assign(room_id, group)

        if auto_assign_team:
            # 0 point no bid (incl team point/roster update)
            # Only return state, alert frontend
            return {
                "status": "auto_assigned",
                "player_info": player_info,
                "team_id": auto_assign_team,
                "message": f"[{player_info.get('name', next_player_id)}] 선수는 \
                {group} 포지션 마지막 남은 팀인 [{auto_assign_team}]에 0포인트로 자동 합류합니다!"
            }

        # if not auto join, reset auction state
        new_state = {
            "current_player": next_player_id,
            "highest_bid": 0,
            "highest_bidder": None,
            "timer_ends_at": None
        }

        await redis_client.set(state_key, json.dumps(new_state))

        return {
            "status": "started",
            "state": new_state,
            "player_info": player_info
        }


    @classmethod
    async def initialize_auction(cls, room_id: str, players: list, teams: list):
        """
        Reset data before auction and mix players randomly
        Give each team 1000 points
        """
        queue_key = f"auction:{room_id}:queue"
        players_key = f"auction:{room_id}:players"
        teams_key = f"auction:{room_id}:teams"
        state_key = f"auction:{room_id}:state"

        # Garbage collection
        await redis_client.delete(queue_key, players_key, teams_key, state_key)
        random.shuffle(players)

        # Insert players into queue
        player_ids = []
        for player in players:
            player_id = player["id"]
            player_ids.append(player_id)

            # Init players
            player_data = {
                "name": player["name"],
                "group": player["group"], # eg: "Top", "Jungle"
                "retry_count": 0 # retry reset to 0
            }
            await redis_client.hset(players_key, player_id, json.dumps(player_data))

        # list unpacking push everything in
        if player_ids:
            await redis_client.rpush(queue_key, *player_ids)

        # Init each team to 1000 points
        for team_id in teams:
            team_data = {
                "remaining_points": 1000,
                "acquired_players": {} # eg: {"Top": "PlayerA", "Jungle": None}
            }
            await redis_client.hset(teams_key, team_id, json.dumps(team_data))

        return {"status": "initialized", "message": f"{len(players)}명의 선수와 \
                {len(teams)}개 팀 세팅 완료!"}
