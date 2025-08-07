from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
import asyncio
import json
import os
import requests
import aiohttp
import hmac
import hashlib
from datetime import datetime, timedelta
from typing import Dict, List, Set, Optional, Any
from dataclasses import dataclass, asdict
from enum import Enum
import logging
from math import radians, cos, sin, asin, sqrt
import uuid

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="TRACE-M Lightning Strike Intelligence API", version="1.0.0")

# Enable CORS for web dashboard access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure appropriately for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# API Configuration
XWEATHER_CLIENT_ID = "3VliKFz0Jt1f3nO80m4BQ"
XWEATHER_CLIENT_SECRET = "J7N9tGhol5sNgSRT4Nrm7CcS6Ze9QSyVyCgc57n1"
GOOGLE_MAPS_KEY = "AIzaSyBPCy5_wBDMfTQ40dFxOXmMCy1eIVaxGk0"
REGRID_TOKEN = "eyJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJyZWdyaWQuY29tIiwiaWF0IjoxNzU0MjcyNDgwLCJleHAiOjE3NTY4NjQ0ODAsInUiOjU2OTc1OCwiZyI6MjMxNTMsImNhcCI6InBhOnRzOnBzOmJmOm1hOnR5OmVvOnpvOnNiIn0.p1RdGgc9TmzmiAR6dQmn6Xf-Zhkp7fJEXUh9lLDddRM"
HUNTER_IO_KEY = "4b9cdb651327ba87410db116d24d720751971c00"
N8N_WEBHOOK = "https://your-n8n-instance.com/webhook/trace-m-leads"

# Data Models
class LightningStrikeType(Enum):
    CLOUD_TO_GROUND = "cg"
    INTRACLOUD = "ic"

@dataclass
class LightningStrike:
    id: str
    latitude: float
    longitude: float
    timestamp: datetime
    strike_type: LightningStrikeType
    peak_amperage: int
    polarity: str
    num_sensors: int
    age_seconds: int
    distance_km: Optional[float] = None
    bearing: Optional[str] = None
    intensity_category: Optional[str] = None
    region: Optional[str] = None

class MessageType(Enum):
    LIGHTNING_STRIKE = "lightning_strike"
    HISTORICAL_DATA = "historical_data"
    PROPERTY_DATA = "property_data"
    LEAD_ALERT = "lead_alert"
    SYSTEM_STATUS = "system_status"
    ERROR = "error"
    PING = "ping"
    PONG = "pong"

# WebSocket Connection Manager
class ConnectionManager:
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()
        self.location_subscribers: Dict[str, Set[WebSocket]] = {}
    
    async def connect(self, websocket: WebSocket, location_key: str = "global"):
        await websocket.accept()
        self.active_connections.add(websocket)
        
        if location_key not in self.location_subscribers:
            self.location_subscribers[location_key] = set()
        self.location_subscribers[location_key].add(websocket)
        
        logger.info(f"New connection established for location: {location_key}")
    
    def disconnect(self, websocket: WebSocket, location_key: str = "global"):
        self.active_connections.discard(websocket)
        if location_key in self.location_subscribers:
            self.location_subscribers[location_key].discard(websocket)
        
        logger.info(f"Connection disconnected for location: {location_key}")
    
    async def broadcast_global(self, data: Dict):
        disconnected = set()
        for connection in self.active_connections.copy():
            try:
                await connection.send_json(data)
            except Exception as e:
                logger.error(f"Error broadcasting globally: {e}")
                disconnected.add(connection)
        
        for connection in disconnected:
            self.active_connections.discard(connection)

manager = ConnectionManager()

# Lightning Data Processor
class LightningDataProcessor:
    def __init__(self):
        self.strike_cache = {}
        
    def _is_new_strike(self, strike_data: Dict) -> bool:
        strike_id = strike_data.get('id')
        if strike_id in self.strike_cache:
            return False
        
        self.strike_cache[strike_id] = datetime.now()
        
        # Clean old cache entries
        cutoff_time = datetime.now() - timedelta(minutes=5)
        self.strike_cache = {
            k: v for k, v in self.strike_cache.items() 
            if v > cutoff_time
        }
        
        return True
    
    def _enrich_strike_data(self, strike_data: Dict) -> Dict:
        # Calculate intensity category
        amperage = strike_data['peak_amperage']
        if amperage < 10000:
            intensity = 'low'
        elif amperage < 50000:
            intensity = 'medium'
        else:
            intensity = 'high'
        
        strike_data['intensity_category'] = intensity
        strike_data['processed_at'] = datetime.now().isoformat()
        
        # Add region identification
        lat, lon = strike_data['coordinates']['latitude'], strike_data['coordinates']['longitude']
        if lat >= 40 and lon >= -125 and lon <= -66:
            region = 'continental_us'
        elif lat >= 25 and lat < 40 and lon >= -125 and lon <= -66:
            region = 'southern_us'
        else:
            region = 'other'
        
        strike_data['region'] = region
        
        return strike_data

processor = LightningDataProcessor()

# Property Risk Assessment
class PropertyRiskAssessor:
    def __init__(self):
        self.risk_thresholds = {
            'high': {'distance': 5, 'strike_count': 5},
            'medium': {'distance': 15, 'strike_count': 3},
            'low': {'distance': 30, 'strike_count': 1}
        }
    
    def calculate_property_risk(self, property_lat: float, property_lon: float, strikes: List[Dict]) -> Dict:
        nearby_strikes = []
        
        for strike in strikes:
            distance = self._calculate_distance(
                property_lat, property_lon,
                strike['coordinates']['latitude'],
                strike['coordinates']['longitude']
            )
            
            if distance <= 30:  # 30km radius
                strike['distance_km'] = distance
                nearby_strikes.append(strike)
        
        # Sort by distance
        nearby_strikes.sort(key=lambda x: x['distance_km'])
        
        # Calculate risk level
        risk_level = self._assess_risk_level(nearby_strikes)
        
        return {
            'risk_level': risk_level,
            'nearby_strikes': nearby_strikes[:10],  # Top 10 closest
            'total_strikes': len(nearby_strikes),
            'assessment_time': datetime.now().isoformat()
        }
    
    def _calculate_distance(self, lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        lat1, lon1, lat2, lon2 = map(radians, [lat1, lon1, lat2, lon2])
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        a = sin(dlat/2)**2 + cos(lat1) * cos(lat2) * sin(dlon/2)**2
        c = 2 * asin(sqrt(a))
        r = 6371  # Earth's radius in kilometers
        return c * r
    
    def _assess_risk_level(self, strikes: List[Dict]) -> str:
        if not strikes:
            return 'none'
        
        high_intensity_close = sum(1 for s in strikes if s['distance_km'] <= 5 and s['intensity_category'] == 'high')
        medium_close = sum(1 for s in strikes if s['distance_km'] <= 15)
        
        if high_intensity_close >= 2:
            return 'critical'
        elif high_intensity_close >= 1 or medium_close >= 5:
            return 'high'
        elif medium_close >= 3:
            return 'medium'
        else:
            return 'low'

risk_assessor = PropertyRiskAssessor()

# Mock Lightning Strike Generator (for demonstration)
class MockStrikeGenerator:
    def __init__(self):
        self.locations = [
            {"lat": 40.7128, "lon": -74.0060, "name": "New York"},
            {"lat": 34.0522, "lon": -118.2437, "name": "Los Angeles"},
            {"lat": 41.8781, "lon": -87.6298, "name": "Chicago"},
            {"lat": 29.7604, "lon": -95.3698, "name": "Houston"},
            {"lat": 33.4484, "lon": -112.0740, "name": "Phoenix"},
            {"lat": 25.7617, "lon": -80.1918, "name": "Miami"}
        ]
        self.running = False
    
    async def start_generating(self):
        self.running = True
        while self.running:
            strike = self._generate_random_strike()
            await self._broadcast_strike(strike)
            await asyncio.sleep(2)  # Generate a strike every 2 seconds
    
    def _generate_random_strike(self) -> Dict:
        import random
        
        location = random.choice(self.locations)
        
        # Add some random offset
        lat_offset = random.uniform(-0.5, 0.5)
        lon_offset = random.uniform(-0.5, 0.5)
        
        strike_data = {
            'id': str(uuid.uuid4()),
            'timestamp': datetime.now().isoformat(),
            'coordinates': {
                'latitude': location["lat"] + lat_offset,
                'longitude': location["lon"] + lon_offset
            },
            'strike_type': random.choice(['cg', 'ic']),
            'peak_amperage': random.randint(5000, 80000),
            'polarity': random.choice(['positive', 'negative']),
            'num_sensors': random.randint(3, 8),
            'age_seconds': random.randint(10, 120)
        }
        
        return processor._enrich_strike_data(strike_data)
    
    async def _broadcast_strike(self, strike_data: Dict):
        message = {
            'type': 'lightning_strike',
            'timestamp': datetime.now().isoformat(),
            'data': strike_data
        }
        
        await manager.broadcast_global(message)
        logger.info(f"Generated and broadcast lightning strike at {strike_data['coordinates']['latitude']:.4f}, {strike_data['coordinates']['longitude']:.4f}")
    
    def stop_generating(self):
        self.running = False

mock_generator = MockStrikeGenerator()

# API Endpoints
@app.get("/")
async def root():
    return {"message": "TRACE-M Lightning Strike Intelligence API", "version": "1.0.0"}

@app.get("/api/health")
async def health_check():
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "active_connections": len(manager.active_connections)
    }

@app.post("/api/lightning/recent")
async def get_recent_strikes(request: Dict):
    """Get recent lightning strikes for a location"""
    try:
        latitude = request.get('latitude')
        longitude = request.get('longitude')
        radius_km = request.get('radius_km', 50)
        
        if not latitude or not longitude:
            raise HTTPException(status_code=400, detail="Latitude and longitude required")
        
        # For demo, generate some mock strikes
        mock_strikes = []
        for i in range(10):
            import random
            lat_offset = random.uniform(-0.1, 0.1)
            lon_offset = random.uniform(-0.1, 0.1)
            
            strike = {
                'id': str(uuid.uuid4()),
                'latitude': latitude + lat_offset,
                'longitude': longitude + lon_offset,
                'timestamp': (datetime.now() - timedelta(minutes=random.randint(1, 60))).isoformat(),
                'peak_amperage': random.randint(5000, 60000),
                'strike_type': random.choice(['cg', 'ic']),
                'intensity_category': random.choice(['low', 'medium', 'high']),
                'distance_km': random.uniform(1, radius_km)
            }
            mock_strikes.append(strike)
        
        return {
            "strikes": mock_strikes,
            "count": len(mock_strikes),
            "center": {"latitude": latitude, "longitude": longitude},
            "radius_km": radius_km
        }
        
    except Exception as e:
        logger.error(f"Error retrieving strikes: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/property/risk")
async def assess_property_risk(request: Dict):
    """Assess lightning risk for a property"""
    try:
        latitude = request.get('latitude')
        longitude = request.get('longitude')
        
        if not latitude or not longitude:
            raise HTTPException(status_code=400, detail="Property coordinates required")
        
        # Generate mock recent strikes
        recent_strikes = []
        for i in range(15):
            import random
            lat_offset = random.uniform(-0.2, 0.2)
            lon_offset = random.uniform(-0.2, 0.2)
            
            strike = {
                'coordinates': {
                    'latitude': latitude + lat_offset,
                    'longitude': longitude + lon_offset
                },
                'peak_amperage': random.randint(5000, 70000),
                'intensity_category': random.choice(['low', 'medium', 'high']),
                'timestamp': (datetime.now() - timedelta(hours=random.randint(1, 24))).isoformat()
            }
            recent_strikes.append(strike)
        
        risk_assessment = risk_assessor.calculate_property_risk(latitude, longitude, recent_strikes)
        
        return risk_assessment
        
    except Exception as e:
        logger.error(f"Error assessing property risk: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/config")
async def get_config():
    """Get client configuration"""
    return {
        "google_maps_key": GOOGLE_MAPS_KEY,
        "features": {
            "real_time_strikes": True,
            "property_assessment": True,
            "lead_generation": True,
            "automation": True
        }
    }

# WebSocket Endpoint
@app.websocket("/api/ws/lightning/{client_id}")
async def lightning_websocket(websocket: WebSocket, client_id: str):
    """WebSocket endpoint for real-time lightning data"""
    location_key = "global"
    
    try:
        await manager.connect(websocket, location_key)
        
        # Send welcome message
        welcome_msg = {
            'type': 'system_status',
            'timestamp': datetime.now().isoformat(),
            'data': {"status": "connected", "client_id": client_id}
        }
        await websocket.send_json(welcome_msg)
        
        # Start mock strike generation for demo
        if not mock_generator.running:
            asyncio.create_task(mock_generator.start_generating())
        
        while True:
            try:
                # Receive client messages
                data = await websocket.receive_json()
                
                if data.get('type') == 'ping':
                    pong_msg = {
                        'type': 'pong',
                        'timestamp': datetime.now().isoformat()
                    }
                    await websocket.send_json(pong_msg)
                    
            except WebSocketDisconnect:
                break
            except Exception as e:
                error_msg = {
                    'type': 'error',
                    'timestamp': datetime.now().isoformat(),
                    'error': f"Message processing error: {str(e)}"
                }
                await websocket.send_json(error_msg)
                
    except Exception as e:
        logger.error(f"WebSocket error for client {client_id}: {e}")
    finally:
        manager.disconnect(websocket, location_key)

# Startup/Shutdown Events
@app.on_event("startup")
async def startup_event():
    logger.info("TRACE-M Lightning Strike Intelligence API started")

@app.on_event("shutdown") 
async def shutdown_event():
    mock_generator.stop_generating()
    logger.info("TRACE-M Lightning Strike Intelligence API shutting down")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001)