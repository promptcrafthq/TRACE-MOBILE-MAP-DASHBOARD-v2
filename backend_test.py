#!/usr/bin/env python3

import requests
import websocket
import json
import sys
import time
import threading
from datetime import datetime
from typing import Dict, List

class LightningAPITester:
    def __init__(self, base_url="https://8823be91-5a26-4293-a043-797f05779802.preview.emergentagent.com"):
        self.base_url = base_url
        self.tests_run = 0
        self.tests_passed = 0
        self.ws_messages = []
        self.ws_connected = False
        self.ws_error = None

    def run_test(self, name, method, endpoint, expected_status, data=None, timeout=10):
        """Run a single API test"""
        url = f"{self.base_url}/{endpoint}"
        headers = {'Content-Type': 'application/json'}

        self.tests_run += 1
        print(f"\n🔍 Testing {name}...")
        print(f"   URL: {url}")
        
        try:
            if method == 'GET':
                response = requests.get(url, headers=headers, timeout=timeout)
            elif method == 'POST':
                response = requests.post(url, json=data, headers=headers, timeout=timeout)
            else:
                print(f"❌ Unsupported method: {method}")
                return False, {}

            success = response.status_code == expected_status
            if success:
                self.tests_passed += 1
                print(f"✅ Passed - Status: {response.status_code}")
                try:
                    response_data = response.json()
                    print(f"   Response keys: {list(response_data.keys()) if isinstance(response_data, dict) else 'Non-dict response'}")
                    return True, response_data
                except:
                    print(f"   Response: {response.text[:200]}...")
                    return True, {}
            else:
                print(f"❌ Failed - Expected {expected_status}, got {response.status_code}")
                print(f"   Response: {response.text[:200]}...")
                return False, {}

        except requests.exceptions.Timeout:
            print(f"❌ Failed - Request timeout after {timeout}s")
            return False, {}
        except Exception as e:
            print(f"❌ Failed - Error: {str(e)}")
            return False, {}

    def test_health_endpoint(self):
        """Test the health check endpoint"""
        success, response = self.run_test(
            "Health Check",
            "GET", 
            "api/health",
            200
        )
        
        if success and response:
            expected_keys = ['status', 'timestamp', 'active_connections']
            missing_keys = [key for key in expected_keys if key not in response]
            if missing_keys:
                print(f"   ⚠️  Missing expected keys: {missing_keys}")
            else:
                print(f"   ✅ All expected keys present")
                print(f"   Status: {response.get('status')}")
                print(f"   Active connections: {response.get('active_connections')}")
        
        return success

    def test_config_endpoint(self):
        """Test the configuration endpoint"""
        success, response = self.run_test(
            "Configuration",
            "GET",
            "api/config", 
            200
        )
        
        if success and response:
            expected_keys = ['google_maps_key', 'features']
            missing_keys = [key for key in expected_keys if key not in response]
            if missing_keys:
                print(f"   ⚠️  Missing expected keys: {missing_keys}")
            else:
                print(f"   ✅ All expected keys present")
                features = response.get('features', {})
                print(f"   Features enabled: {list(features.keys())}")
        
        return success

    def test_recent_strikes_endpoint(self):
        """Test the recent lightning strikes endpoint"""
        test_data = {
            "latitude": 40.7128,
            "longitude": -74.0060,
            "radius_km": 50
        }
        
        success, response = self.run_test(
            "Recent Lightning Strikes",
            "POST",
            "api/lightning/recent",
            200,
            data=test_data
        )
        
        if success and response:
            expected_keys = ['strikes', 'count', 'center', 'radius_km']
            missing_keys = [key for key in expected_keys if key not in response]
            if missing_keys:
                print(f"   ⚠️  Missing expected keys: {missing_keys}")
            else:
                print(f"   ✅ All expected keys present")
                print(f"   Strike count: {response.get('count')}")
                print(f"   Center: {response.get('center')}")
                
                # Validate strike data structure
                strikes = response.get('strikes', [])
                if strikes:
                    first_strike = strikes[0]
                    strike_keys = ['id', 'latitude', 'longitude', 'timestamp', 'peak_amperage']
                    missing_strike_keys = [key for key in strike_keys if key not in first_strike]
                    if missing_strike_keys:
                        print(f"   ⚠️  Strike missing keys: {missing_strike_keys}")
                    else:
                        print(f"   ✅ Strike data structure valid")
        
        return success

    def test_property_risk_endpoint(self):
        """Test the property risk assessment endpoint"""
        test_data = {
            "latitude": 40.7128,
            "longitude": -74.0060
        }
        
        success, response = self.run_test(
            "Property Risk Assessment",
            "POST",
            "api/property/risk",
            200,
            data=test_data
        )
        
        if success and response:
            expected_keys = ['risk_level', 'nearby_strikes', 'total_strikes', 'assessment_time']
            missing_keys = [key for key in expected_keys if key not in response]
            if missing_keys:
                print(f"   ⚠️  Missing expected keys: {missing_keys}")
            else:
                print(f"   ✅ All expected keys present")
                print(f"   Risk level: {response.get('risk_level')}")
                print(f"   Total strikes: {response.get('total_strikes')}")
                print(f"   Nearby strikes: {len(response.get('nearby_strikes', []))}")
        
        return success

    def test_invalid_endpoints(self):
        """Test error handling for invalid requests"""
        print(f"\n🔍 Testing Error Handling...")
        
        # Test missing required fields
        success1, _ = self.run_test(
            "Missing latitude in recent strikes",
            "POST",
            "api/lightning/recent",
            400,
            data={"longitude": -74.0060}
        )
        
        success2, _ = self.run_test(
            "Missing coordinates in property risk",
            "POST", 
            "api/property/risk",
            400,
            data={}
        )
        
        # Test non-existent endpoint
        success3, _ = self.run_test(
            "Non-existent endpoint",
            "GET",
            "api/nonexistent",
            404
        )
        
        return success1 and success2 and success3

    def on_ws_message(self, ws, message):
        """WebSocket message handler"""
        try:
            data = json.loads(message)
            self.ws_messages.append(data)
            print(f"   📨 Received: {data.get('type', 'unknown')} message")
            
            # Handle ping/pong
            if data.get('type') == 'ping':
                pong_msg = {'type': 'pong', 'timestamp': datetime.now().isoformat()}
                ws.send(json.dumps(pong_msg))
                print(f"   📤 Sent pong response")
                
        except Exception as e:
            print(f"   ❌ Error processing message: {e}")

    def on_ws_error(self, ws, error):
        """WebSocket error handler"""
        self.ws_error = str(error)
        print(f"   ❌ WebSocket error: {error}")

    def on_ws_close(self, ws, close_status_code, close_msg):
        """WebSocket close handler"""
        print(f"   🔌 WebSocket closed: {close_status_code} - {close_msg}")

    def on_ws_open(self, ws):
        """WebSocket open handler"""
        self.ws_connected = True
        print(f"   ✅ WebSocket connected")
        
        # Send a ping message
        ping_msg = {'type': 'ping', 'timestamp': datetime.now().isoformat()}
        ws.send(json.dumps(ping_msg))
        print(f"   📤 Sent ping message")

    def test_websocket_connection(self):
        """Test WebSocket real-time connection"""
        print(f"\n🔍 Testing WebSocket Connection...")
        
        # Convert HTTP URL to WebSocket URL
        ws_url = self.base_url.replace('https://', 'wss://').replace('http://', 'ws://')
        ws_url = f"{ws_url}/api/ws/lightning/test_client"
        
        print(f"   WebSocket URL: {ws_url}")
        
        try:
            # Create WebSocket connection
            ws = websocket.WebSocketApp(
                ws_url,
                on_open=self.on_ws_open,
                on_message=self.on_ws_message,
                on_error=self.on_ws_error,
                on_close=self.on_ws_close
            )
            
            # Run WebSocket in a separate thread
            ws_thread = threading.Thread(target=ws.run_forever)
            ws_thread.daemon = True
            ws_thread.start()
            
            # Wait for connection and messages
            timeout = 15
            start_time = time.time()
            
            while time.time() - start_time < timeout:
                if self.ws_error:
                    print(f"   ❌ WebSocket connection failed: {self.ws_error}")
                    return False
                    
                if self.ws_connected and len(self.ws_messages) >= 2:  # Welcome + at least one lightning strike
                    break
                    
                time.sleep(0.5)
            
            ws.close()
            
            if not self.ws_connected:
                print(f"   ❌ Failed to establish WebSocket connection within {timeout}s")
                return False
            
            if len(self.ws_messages) == 0:
                print(f"   ❌ No messages received within {timeout}s")
                return False
            
            # Analyze received messages
            print(f"   ✅ Received {len(self.ws_messages)} messages")
            
            message_types = {}
            for msg in self.ws_messages:
                msg_type = msg.get('type', 'unknown')
                message_types[msg_type] = message_types.get(msg_type, 0) + 1
            
            print(f"   Message types: {message_types}")
            
            # Check for expected message types
            expected_types = ['system_status', 'lightning_strike']
            found_types = [t for t in expected_types if t in message_types]
            
            if 'system_status' in message_types:
                print(f"   ✅ Received welcome/status message")
            
            if 'lightning_strike' in message_types:
                print(f"   ✅ Received lightning strike data")
                # Validate lightning strike structure
                lightning_msgs = [msg for msg in self.ws_messages if msg.get('type') == 'lightning_strike']
                if lightning_msgs:
                    strike_data = lightning_msgs[0].get('data', {})
                    required_fields = ['id', 'coordinates', 'timestamp', 'peak_amperage']
                    missing_fields = [f for f in required_fields if f not in strike_data]
                    if missing_fields:
                        print(f"   ⚠️  Lightning strike missing fields: {missing_fields}")
                    else:
                        print(f"   ✅ Lightning strike data structure valid")
            else:
                print(f"   ⚠️  No lightning strike messages received")
            
            if 'pong' in message_types:
                print(f"   ✅ Ping/pong functionality working")
            
            self.tests_run += 1
            if len(found_types) >= 1:  # At least system_status should be present
                self.tests_passed += 1
                return True
            else:
                return False
                
        except Exception as e:
            print(f"   ❌ WebSocket test failed: {e}")
            self.tests_run += 1
            return False

    def run_all_tests(self):
        """Run all backend tests"""
        print("🚀 Starting TRACE-M Lightning Strike Intelligence API Tests")
        print(f"📍 Base URL: {self.base_url}")
        print("=" * 80)
        
        # Test all endpoints
        results = []
        results.append(self.test_health_endpoint())
        results.append(self.test_config_endpoint())
        results.append(self.test_recent_strikes_endpoint())
        results.append(self.test_property_risk_endpoint())
        results.append(self.test_invalid_endpoints())
        results.append(self.test_websocket_connection())
        
        # Print summary
        print("\n" + "=" * 80)
        print("📊 TEST SUMMARY")
        print("=" * 80)
        print(f"Tests Run: {self.tests_run}")
        print(f"Tests Passed: {self.tests_passed}")
        print(f"Tests Failed: {self.tests_run - self.tests_passed}")
        print(f"Success Rate: {(self.tests_passed/self.tests_run*100):.1f}%")
        
        if self.tests_passed == self.tests_run:
            print("🎉 All tests passed!")
            return 0
        else:
            print("❌ Some tests failed!")
            return 1

def main():
    tester = LightningAPITester()
    return tester.run_all_tests()

if __name__ == "__main__":
    sys.exit(main())