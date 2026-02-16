"""
Games Telemetry Event Simulator
"""

import json
import uuid
import random
import time
from datetime import datetime, timedelta
from typing import Dict, List
from dataclasses import dataclass, asdict
from enum import Enum
import argparse

from kafka import KafkaProducer
from kafka.errors import KafkaError
from faker import Faker

fake = Faker()


class EventType(Enum):
    # Session events
    SESSION_START = "session_start"
    SESSION_END = "session_end"
    
    # Gameplay events
    LEVEL_STARTED = "level_started"
    LEVEL_COMPLETED = "level_completed"
    LEVEL_FAILED = "level_failed"
    
    # Monetization events
    PURCHASE_INITIATED = "purchase_initiated"
    PURCHASE_COMPLETED = "purchase_completed"
    PURCHASE_FAILED = "purchase_failed"
    
    # Engagement events
    ACHIEVEMENT_UNLOCKED = "achievement_unlocked"
    TUTORIAL_STARTED = "tutorial_started"
    TUTORIAL_COMPLETED = "tutorial_completed"
    
    # Performance events
    APP_CRASHED = "app_crashed"
    HIGH_LATENCY = "high_latency_detected"
    LOW_FPS = "low_fps_detected"


@dataclass
class GameEvent:
    event_id: str
    timestamp: str
    user_id: str
    session_id: str
    game_id: str
    event_type: str
    event_data: Dict
    device_type: str
    platform: str
    geo_location: str
    app_version: str


class GameEventSimulator:
    GAMES = [
        "netflix_adventure_quest",
        "netflix_puzzle_master",
        "netflix_racing_legends",
        "netflix_strategy_empire",
        "netflix_card_battler"
    ]
    
    PLATFORMS = ["ios", "android", "web"]
    DEVICE_TYPES = ["mobile", "tablet", "desktop"]
    GEO_LOCATIONS = ["US-CA", "US-NY", "US-TX", "UK-LDN", "BR-SP", "IN-MH", "JP-TK"]
    
    def __init__(self, kafka_broker: str = "localhost:9092", topic: str = "game-events"):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_broker,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            compression_type='snappy', 
            acks='all',  # Ensure durability
            retries=3
        )
        
        # Track active sessions for realistic event sequences
        self.active_sessions: Dict[str, Dict] = {}
        
        print(f"Kafka producer initialized: {kafka_broker}")
        print(f"Publishing to topic: {topic}")
    
    def generate_event(self) -> GameEvent:
        """Generate a single realistic game event"""
        
        # 70% chance to use existing session, 30% to create new
        if self.active_sessions and random.random() < 0.7:
            session_id, session_data = random.choice(list(self.active_sessions.items()))
            user_id = session_data["user_id"]
            game_id = session_data["game_id"]
            platform = session_data["platform"]
            device_type = session_data["device_type"]
            geo_location = session_data["geo_location"]
        else:
            session_id = str(uuid.uuid4())
            user_id = f"user_{random.randint(1000, 9999)}"
            game_id = random.choice(self.GAMES)
            platform = random.choice(self.PLATFORMS)
            device_type = random.choice(self.DEVICE_TYPES)
            geo_location = random.choice(self.GEO_LOCATIONS)
            
            # Store new session
            self.active_sessions[session_id] = {
                "user_id": user_id,
                "game_id": game_id,
                "platform": platform,
                "device_type": device_type,
                "geo_location": geo_location,
                "level": 1,
                "start_time": datetime.utcnow()
            }
        
        # Select event type based on realistic probabilities
        event_type = self._select_event_type(session_id)
        event_data = self._generate_event_data(event_type, session_id)
        
        # Create event
        event = GameEvent(
            event_id=str(uuid.uuid4()),
            timestamp=datetime.utcnow().isoformat() + "Z",
            user_id=user_id,
            session_id=session_id,
            game_id=game_id,
            event_type=event_type.value,
            event_data=event_data,
            device_type=device_type,
            platform=platform,
            geo_location=geo_location,
            app_version=f"v{random.randint(1, 3)}.{random.randint(0, 9)}.{random.randint(0, 20)}"
        )
        
        # Clean up old sessions (simulate session end after 10 min)
        self._cleanup_old_sessions()
        
        return event
    
    def _select_event_type(self, session_id: str) -> EventType:
        """Select event type based on realistic probability distribution"""
        
        # New session starts with SESSION_START
        session_data = self.active_sessions.get(session_id)
        if session_data and not session_data.get("started"):
            session_data["started"] = True
            return EventType.SESSION_START
        
        probabilities = {
            EventType.LEVEL_STARTED: 0.25,
            EventType.LEVEL_COMPLETED: 0.20,
            EventType.LEVEL_FAILED: 0.10,
            EventType.PURCHASE_INITIATED: 0.05,
            EventType.PURCHASE_COMPLETED: 0.03,
            EventType.ACHIEVEMENT_UNLOCKED: 0.08,
            EventType.SESSION_END: 0.10,
            EventType.APP_CRASHED: 0.01,
            EventType.HIGH_LATENCY: 0.03,
            EventType.LOW_FPS: 0.05,
            EventType.TUTORIAL_STARTED: 0.05,
            EventType.TUTORIAL_COMPLETED: 0.05
        }
        
        event_types = list(probabilities.keys())
        weights = list(probabilities.values())
        
        return random.choices(event_types, weights=weights)[0]
    
    def _generate_event_data(self, event_type: EventType, session_id: str) -> Dict:
        """Generate event-specific data payload"""
        
        session_data = self.active_sessions.get(session_id, {})
        level = session_data.get("level", 1)
        
        if event_type == EventType.SESSION_START:
            return {
                "session_duration_estimate": random.randint(300, 3600),
                "is_new_user": random.random() < 0.1
            }
        
        elif event_type == EventType.SESSION_END:
            # End session and remove from active sessions
            start_time = session_data.get("start_time", datetime.utcnow())
            duration = (datetime.utcnow() - start_time).total_seconds()
            if session_id in self.active_sessions:
                del self.active_sessions[session_id]
            return {
                "session_duration_seconds": int(duration),
                "total_levels_played": random.randint(1, 20)
            }
        
        elif event_type in [EventType.LEVEL_STARTED, EventType.LEVEL_COMPLETED, EventType.LEVEL_FAILED]:
            data = {
                "level_id": level,
                "difficulty": random.choice(["easy", "medium", "hard"]),
                "attempts": random.randint(1, 5)
            }
            
            if event_type == EventType.LEVEL_COMPLETED:
                data.update({
                    "score": random.randint(500, 5000),
                    "duration_seconds": random.randint(60, 600),
                    "stars": random.randint(1, 3)
                })
                # Advance to next level
                session_data["level"] = level + 1
            
            elif event_type == EventType.LEVEL_FAILED:
                data.update({
                    "reason": random.choice(["time_expired", "lives_depleted", "objective_failed"]),
                    "progress_percent": random.randint(20, 90)
                })
            
            return data
        
        elif event_type in [EventType.PURCHASE_INITIATED, EventType.PURCHASE_COMPLETED, EventType.PURCHASE_FAILED]:
            return {
                "item_id": f"item_{random.randint(1, 50)}",
                "item_type": random.choice(["power_up", "cosmetic", "currency", "subscription"]),
                "price_usd": round(random.uniform(0.99, 49.99), 2),
                "currency": random.choice(["USD", "EUR", "GBP", "JPY"])
            }
        
        elif event_type == EventType.ACHIEVEMENT_UNLOCKED:
            return {
                "achievement_id": f"achievement_{random.randint(1, 100)}",
                "achievement_name": fake.catch_phrase(),
                "rarity": random.choice(["common", "rare", "epic", "legendary"])
            }
        
        elif event_type == EventType.APP_CRASHED:
            return {
                "error_code": f"ERR_{random.randint(1000, 9999)}",
                "stack_trace": "Simulated crash",
                "memory_mb": random.randint(100, 500)
            }
        
        elif event_type == EventType.HIGH_LATENCY:
            return {
                "latency_ms": random.randint(500, 2000),
                "server_region": random.choice(["us-west-1", "us-east-1", "eu-west-1"])
            }
        
        elif event_type == EventType.LOW_FPS:
            return {
                "fps": random.randint(10, 25),
                "target_fps": 60,
                "device_temperature": random.randint(40, 80)
            }
        
        else:
            return {}
    
    def _cleanup_old_sessions(self):
        """Remove sessions older than 10 minutes"""
        now = datetime.utcnow()
        to_remove = []
        
        for session_id, session_data in self.active_sessions.items():
            start_time = session_data.get("start_time")
            if start_time and (now - start_time).total_seconds() > 600:
                to_remove.append(session_id)
        
        for session_id in to_remove:
            del self.active_sessions[session_id]
    
    def publish_event(self, event: GameEvent):
        try:
            future = self.producer.send(self.topic, value=asdict(event))
        except KafkaError as e:
            print(f"Kafka error: {e}")
    
    def run(self, rate: int = 100, duration: int = None):
        """
        Run event simulator
        
        Args:
            rate: Events per second
            duration: Total duration in seconds (None = infinite)
        """
        interval = 1.0 / rate
        start_time = time.time()
        event_count = 0
        
        print(f"\nStarting event simulation at {rate} events/second")
        print(f"Duration: {'Infinite' if duration is None else f'{duration}s'}")
        print(f"Active sessions will be tracked for realistic event sequences\n")
        
        try:
            while True:
                if duration and (time.time() - start_time) > duration:
                    break
                
                event = self.generate_event()
                self.publish_event(event)
                event_count += 1
                
                # Log progress every 100 events
                if event_count % 100 == 0:
                    elapsed = time.time() - start_time
                    actual_rate = event_count / elapsed if elapsed > 0 else 0
                    print(f"Events published: {event_count} | "
                          f"Rate: {actual_rate:.1f}/s | "
                          f"Active sessions: {len(self.active_sessions)}")
                
                time.sleep(interval)
        
        except KeyboardInterrupt:
            print("\n\nSimulation stopped by user")
        
        finally:
            self.producer.flush()
            self.producer.close()
            
            elapsed = time.time() - start_time
            print(f"\nSimulation complete!")
            print(f"Total events: {event_count}")
            print(f"Duration: {elapsed:.1f}s")
            print(f"Average rate: {event_count/elapsed:.1f} events/s")


def main():
    parser = argparse.ArgumentParser(
        description="Netflix Games Analytics Platform - Event Simulator"
    )
    parser.add_argument(
        "--broker",
        default="localhost:9092",
        help="Kafka broker address (default: localhost:9092)"
    )
    parser.add_argument(
        "--topic",
        default="game-events",
        help="Kafka topic name (default: game-events)"
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=100,
        help="Events per second (default: 100)"
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=None,
        help="Duration in seconds (default: infinite)"
    )
    
    args = parser.parse_args()
    
    # Create simulator and run
    simulator = GameEventSimulator(kafka_broker=args.broker, topic=args.topic)
    simulator.run(rate=args.rate, duration=args.duration)


if __name__ == "__main__":
    main()
