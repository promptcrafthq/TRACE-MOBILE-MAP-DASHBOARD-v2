import React, { useState, useEffect, useRef } from 'react';
import './App.css';

const App = () => {
  const [isConnected, setIsConnected] = useState(false);
  const [strikes, setStrikes] = useState([]);
  const [propertyRisk, setPropertyRisk] = useState(null);
  const [selectedLocation, setSelectedLocation] = useState({ lat: 40.7128, lng: -74.0060 });
  const [map, setMap] = useState(null);
  const [markers, setMarkers] = useState(new Map());
  const [config, setConfig] = useState(null);
  const [stats, setStats] = useState({ total: 0, high: 0, medium: 0, low: 0 });
  const [isAssessing, setIsAssessing] = useState(false);
  
  const mapRef = useRef(null);
  const wsRef = useRef(null);
  const heatmapRef = useRef(null);

  // Load Google Maps API
  useEffect(() => {
    loadGoogleMaps();
    loadConfig();
    return () => {
      if (wsRef.current) {
        wsRef.current.close();
      }
    };
  }, []);

  const loadConfig = async () => {
    try {
      const response = await fetch(`${process.env.REACT_APP_BACKEND_URL}/api/config`);
      const configData = await response.json();
      setConfig(configData);
    } catch (error) {
      console.error('Failed to load config:', error);
    }
  };

  const loadGoogleMaps = () => {
    if (window.google) {
      initializeMap();
      return;
    }

    const script = document.createElement('script');
    script.src = `https://maps.googleapis.com/maps/api/js?key=${process.env.REACT_APP_GOOGLE_MAPS_KEY || 'AIzaSyBPCy5_wBDMfTQ40dFxOXmMCy1eIVaxGk0'}&libraries=visualization&callback=initMap`;
    script.async = true;
    script.defer = true;
    window.initMap = initializeMap;
    document.head.appendChild(script);
  };

  const initializeMap = () => {
    if (!mapRef.current || !window.google) return;

    const mapInstance = new window.google.maps.Map(mapRef.current, {
      zoom: 6,
      center: selectedLocation,
      styles: [
        {
          featureType: "all",
          stylers: [{ saturation: -80 }]
        },
        {
          featureType: "poi",
          stylers: [{ visibility: "off" }]
        },
        {
          featureType: "transit",
          stylers: [{ visibility: "off" }]
        }
      ],
      mapTypeControl: true,
      streetViewControl: false,
      fullscreenControl: true
    });

    // Initialize heatmap layer
    const heatmapData = [];
    const heatmap = new window.google.maps.visualization.HeatmapLayer({
      data: heatmapData,
      radius: 50,
      opacity: 0.6,
      gradient: [
        'rgba(0, 255, 255, 0)',
        'rgba(0, 255, 255, 1)',
        'rgba(0, 191, 255, 1)',
        'rgba(0, 127, 255, 1)',
        'rgba(0, 63, 255, 1)',
        'rgba(0, 0, 255, 1)',
        'rgba(0, 0, 223, 1)',
        'rgba(0, 0, 191, 1)',
        'rgba(0, 0, 159, 1)',
        'rgba(0, 0, 127, 1)',
        'rgba(63, 0, 91, 1)',
        'rgba(127, 0, 63, 1)',
        'rgba(191, 0, 31, 1)',
        'rgba(255, 0, 0, 1)'
      ]
    });
    
    heatmap.setMap(mapInstance);
    heatmapRef.current = { data: heatmapData, layer: heatmap };

    // Add click listener for property risk assessment
    mapInstance.addListener('click', async (event) => {
      const lat = event.latLng.lat();
      const lng = event.latLng.lng();
      setSelectedLocation({ lat, lng });
      await assessPropertyRisk(lat, lng);
    });

    setMap(mapInstance);
    initializeWebSocket();
  };

  const initializeWebSocket = () => {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${protocol}//${window.location.host}/api/ws/lightning/dashboard_${Date.now()}`;
    
    const ws = new WebSocket(wsUrl);
    
    ws.onopen = () => {
      setIsConnected(true);
      console.log('Connected to lightning data stream');
    };
    
    ws.onmessage = (event) => {
      const message = JSON.parse(event.data);
      handleWebSocketMessage(message);
    };
    
    ws.onclose = () => {
      setIsConnected(false);
      console.log('Disconnected from lightning data stream');
      // Reconnect after 5 seconds
      setTimeout(initializeWebSocket, 5000);
    };
    
    ws.onerror = (error) => {
      console.error('WebSocket error:', error);
    };
    
    wsRef.current = ws;
  };

  const handleWebSocketMessage = (message) => {
    switch (message.type) {
      case 'lightning_strike':
        addStrikeToMap(message.data);
        updateStats(message.data);
        break;
      case 'system_status':
        console.log('System status:', message.data);
        break;
      case 'ping':
        if (wsRef.current) {
          wsRef.current.send(JSON.stringify({ type: 'pong' }));
        }
        break;
      default:
        console.log('Unknown message type:', message.type);
    }
  };

  const addStrikeToMap = (strikeData) => {
    if (!map || !window.google) return;

    const position = new window.google.maps.LatLng(
      strikeData.coordinates.latitude,
      strikeData.coordinates.longitude
    );

    // Add to heatmap
    if (heatmapRef.current) {
      const weight = strikeData.peak_amperage / 10000;
      heatmapRef.current.data.push({
        location: position,
        weight: Math.min(weight, 5)
      });

      // Limit heatmap data points
      if (heatmapRef.current.data.length > 500) {
        heatmapRef.current.data = heatmapRef.current.data.slice(-400);
      }

      heatmapRef.current.layer.setData(heatmapRef.current.data);
    }

    // Create strike marker
    const markerColor = getIntensityColor(strikeData.intensity_category);
    const markerSize = getMarkerSize(strikeData.peak_amperage);

    // Create custom marker element
    const markerElement = document.createElement('div');
    markerElement.className = 'strike-marker';
    markerElement.style.cssText = `
      width: ${markerSize}px;
      height: ${markerSize}px;
      background: radial-gradient(circle, ${markerColor} 0%, ${markerColor}88 70%, #00000088 100%);
      border-radius: 50%;
      border: 2px solid #ffffff;
      box-shadow: 0 0 ${markerSize/2}px ${markerColor}66;
      animation: strikeFlash 1s ease-out;
      cursor: pointer;
    `;

    // For now, use regular marker (Advanced Markers require newer API setup)
    const marker = new window.google.maps.Marker({
      position: position,
      map: map,
      icon: {
        path: window.google.maps.SymbolPath.CIRCLE,
        scale: markerSize / 4,
        fillColor: markerColor,
        fillOpacity: 0.8,
        strokeColor: '#ffffff',
        strokeWeight: 2
      },
      title: `Lightning Strike - ${(strikeData.peak_amperage / 1000).toFixed(1)}kA`,
      animation: window.google.maps.Animation.DROP
    });

    // Info window
    const infoWindow = new window.google.maps.InfoWindow({
      content: createInfoWindowContent(strikeData)
    });

    marker.addListener('click', () => {
      infoWindow.open(map, marker);
    });

    // Store marker
    const markerId = strikeData.id;
    setMarkers(prev => new Map(prev.set(markerId, marker)));

    // Remove marker after 3 minutes
    setTimeout(() => {
      marker.setMap(null);
      setMarkers(prev => {
        const newMarkers = new Map(prev);
        newMarkers.delete(markerId);
        return newMarkers;
      });
    }, 3 * 60 * 1000);

    // Update strikes list
    setStrikes(prev => [strikeData, ...prev.slice(0, 49)]); // Keep last 50 strikes
  };

  const getIntensityColor = (intensity) => {
    switch (intensity) {
      case 'high': return '#ff0000';
      case 'medium': return '#ffa500';
      case 'low': return '#ffff00';
      default: return '#ffffff';
    }
  };

  const getMarkerSize = (amperage) => {
    if (amperage < 10000) return 12;
    if (amperage < 30000) return 16;
    if (amperage < 50000) return 20;
    return 24;
  };

  const createInfoWindowContent = (strikeData) => {
    return `
      <div style="max-width: 280px; font-family: 'Roboto', sans-serif;">
        <div style="background: linear-gradient(135deg, #1e3c72 0%, #2a5298 100%); color: white; padding: 12px; margin: -8px -8px 12px -8px; border-radius: 8px 8px 0 0;">
          <h3 style="margin: 0; font-size: 16px; font-weight: 600;">⚡ Lightning Strike Detected</h3>
        </div>
        <div style="padding: 0 4px;">
          <p style="margin: 8px 0;"><strong>🕒 Time:</strong> ${new Date(strikeData.timestamp).toLocaleString()}</p>
          <p style="margin: 8px 0;"><strong>📍 Location:</strong> ${strikeData.coordinates.latitude.toFixed(4)}°, ${strikeData.coordinates.longitude.toFixed(4)}°</p>
          <p style="margin: 8px 0;"><strong>⚡ Peak Current:</strong> ${(strikeData.peak_amperage / 1000).toFixed(1)} kA</p>
          <p style="margin: 8px 0;"><strong>🔄 Polarity:</strong> ${strikeData.polarity}</p>
          <p style="margin: 8px 0;"><strong>📊 Type:</strong> ${strikeData.strike_type === 'cg' ? 'Cloud-to-Ground' : 'Intracloud'}</p>
          <p style="margin: 8px 0;"><strong>📈 Intensity:</strong> <span style="color: ${getIntensityColor(strikeData.intensity_category)}; font-weight: bold;">${strikeData.intensity_category.toUpperCase()}</span></p>
          <p style="margin: 8px 0 0 0;"><strong>📡 Sensors:</strong> ${strikeData.num_sensors}</p>
        </div>
      </div>
    `;
  };

  const updateStats = (strikeData) => {
    setStats(prev => ({
      total: prev.total + 1,
      high: prev.high + (strikeData.intensity_category === 'high' ? 1 : 0),
      medium: prev.medium + (strikeData.intensity_category === 'medium' ? 1 : 0),
      low: prev.low + (strikeData.intensity_category === 'low' ? 1 : 0)
    }));
  };

  const assessPropertyRisk = async (lat, lng) => {
    setIsAssessing(true);
    try {
      const response = await fetch(`${process.env.REACT_APP_BACKEND_URL}/api/property/risk`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ latitude: lat, longitude: lng }),
      });

      const riskData = await response.json();
      setPropertyRisk(riskData);
    } catch (error) {
      console.error('Failed to assess property risk:', error);
    } finally {
      setIsAssessing(false);
    }
  };

  const getRiskColor = (riskLevel) => {
    switch (riskLevel) {
      case 'critical': return '#ff0000';
      case 'high': return '#ff4500';
      case 'medium': return '#ffa500';
      case 'low': return '#32cd32';
      case 'none': return '#808080';
      default: return '#ffffff';
    }
  };

  const getRiskIcon = (riskLevel) => {
    switch (riskLevel) {
      case 'critical': return '🚨';
      case 'high': return '⚠️';
      case 'medium': return '⚡';
      case 'low': return '✅';
      case 'none': return '🔘';
      default: return '❓';
    }
  };

  return (
    <div className="app">
      {/* Header */}
      <header className="header">
        <div className="header-content">
          <div className="logo-section">
            <div className="logo">
              <span className="logo-icon">⚡</span>
              <span className="logo-text">TRACE-M</span>
            </div>
            <span className="tagline">Lightning Strike Intelligence</span>
          </div>
          
          <div className="connection-status">
            <div className={`status-indicator ${isConnected ? 'connected' : 'disconnected'}`}>
              <span className="status-dot"></span>
              <span className="status-text">
                {isConnected ? 'Live Data Stream' : 'Connecting...'}
              </span>
            </div>
          </div>
        </div>
      </header>

      {/* Main Dashboard */}
      <main className="dashboard">
        {/* Control Panel */}
        <div className="control-panel">
          {/* Stats Cards */}
          <div className="stats-grid">
            <div className="stat-card total">
              <div className="stat-icon">⚡</div>
              <div className="stat-content">
                <div className="stat-number">{stats.total}</div>
                <div className="stat-label">Total Strikes</div>
              </div>
            </div>
            
            <div className="stat-card high">
              <div className="stat-icon">🔴</div>
              <div className="stat-content">
                <div className="stat-number">{stats.high}</div>
                <div className="stat-label">High Intensity</div>
              </div>
            </div>
            
            <div className="stat-card medium">
              <div className="stat-icon">🟡</div>
              <div className="stat-content">
                <div className="stat-number">{stats.medium}</div>
                <div className="stat-label">Medium Intensity</div>
              </div>
            </div>
            
            <div className="stat-card low">
              <div className="stat-icon">🟢</div>
              <div className="stat-content">
                <div className="stat-number">{stats.low}</div>
                <div className="stat-label">Low Intensity</div>
              </div>
            </div>
          </div>

          {/* Property Risk Assessment */}
          {propertyRisk && (
            <div className="risk-panel">
              <h3>Property Risk Assessment</h3>
              <div className="risk-summary">
                <div className="risk-level" style={{ color: getRiskColor(propertyRisk.risk_level) }}>
                  <span className="risk-icon">{getRiskIcon(propertyRisk.risk_level)}</span>
                  <span className="risk-text">{propertyRisk.risk_level.toUpperCase()} RISK</span>
                </div>
                <div className="risk-details">
                  <div className="detail-item">
                    <span className="detail-label">Nearby Strikes:</span>
                    <span className="detail-value">{propertyRisk.total_strikes}</span>
                  </div>
                  <div className="detail-item">
                    <span className="detail-label">Assessment Time:</span>
                    <span className="detail-value">{new Date(propertyRisk.assessment_time).toLocaleTimeString()}</span>
                  </div>
                </div>
              </div>
            </div>
          )}

          {/* Recent Strikes List */}
          <div className="strikes-panel">
            <h3>Recent Strikes</h3>
            <div className="strikes-list">
              {strikes.slice(0, 10).map((strike) => (
                <div key={strike.id} className="strike-item">
                  <div className="strike-info">
                    <div className="strike-header">
                      <span className="strike-intensity" style={{ color: getIntensityColor(strike.intensity_category) }}>
                        ●
                      </span>
                      <span className="strike-time">
                        {new Date(strike.timestamp).toLocaleTimeString()}
                      </span>
                    </div>
                    <div className="strike-details">
                      <span className="strike-power">{(strike.peak_amperage / 1000).toFixed(1)}kA</span>
                      <span className="strike-type">{strike.strike_type.toUpperCase()}</span>
                    </div>
                  </div>
                </div>
              ))}
            </div>
          </div>
        </div>

        {/* Map Container */}
        <div className="map-container">
          <div className="map-header">
            <h2>Live Lightning Activity</h2>
            <div className="map-legend">
              <div className="legend-item">
                <span className="legend-color high"></span>
                <span>High Intensity (&gt;50kA)</span>
              </div>
              <div className="legend-item">
                <span className="legend-color medium"></span>
                <span>Medium (10-50kA)</span>
              </div>
              <div className="legend-item">
                <span className="legend-color low"></span>
                <span>Low (&lt;10kA)</span>
              </div>
            </div>
          </div>
          <div ref={mapRef} className="map"></div>
          <div className="map-instructions">
            Click anywhere on the map to assess property lightning risk
          </div>
        </div>
      </main>

      {/* Loading Overlay */}
      {isAssessing && (
        <div className="loading-overlay">
          <div className="loading-content">
            <div className="loading-spinner"></div>
            <div className="loading-text">Assessing Property Risk...</div>
          </div>
        </div>
      )}
    </div>
  );
};

export default App;