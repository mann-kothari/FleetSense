
import { useCallback, useEffect, useMemo, useState } from "react";
import {
  ResponsiveContainer, AreaChart, Area, XAxis, YAxis,
  CartesianGrid, Tooltip
} from "recharts";
import {
  Truck, Thermometer, Activity, AlertTriangle, Fuel,
  MapPin, RefreshCw, Package, ShieldCheck, X,
  Clock, Navigation, Search, Wifi, WifiOff
} from "lucide-react";
import {
  MapContainer, TileLayer, CircleMarker, Popup
} from "react-leaflet";
import "leaflet/dist/leaflet.css";
import "./App.css";

const API = "http://localhost:8000";
const MIN_TEMP = 2;
const MAX_TEMP = 8;

function getTruckId(t) {
  return t.truck_id || t.id || "Unknown";
}

function getTemperature(t) {
  return Number(t.temperature_c ?? t.temperature);
}

function getStatus(t) {
  const temp = getTemperature(t);
  if (!Number.isFinite(temp)) return "Unknown";
  if (temp < MIN_TEMP || temp > MAX_TEMP) return "Critical";
  return "Compliant";
}

function getAlertTitle(a) {
  return a.alert_type || a.event_type || a.type || "Fleet alert";
}

function getShipmentLifecycleStatus(shipment) {
  const candidates = [
    shipment?.status,
    shipment?.current_status,
    shipment?.latest_status,
    shipment?.shipment_status,
    shipment?.latest_event?.status,
    shipment?.latest_event?.shipment_status,
    shipment?.latest_event?.event_type,
    shipment?.event_type
  ];
  const value = candidates.find(v =>
    typeof v === "string" && v.trim() && v.toUpperCase() !== "UNKNOWN"
  );
  return value ? value.toUpperCase() : "UNKNOWN";
}

function getShipmentId(shipment) {
  return shipment?.shipment_id || shipment?.id || shipment?.shipmentId || "";
}

function getAlertSeverity(a) {
  const text = `${getAlertTitle(a)} ${a.severity || ""}`.toLowerCase();
  if (text.includes("critical") || text.includes("sustained") ||
      text.includes("excursion") || text.includes("failure")) return "critical";
  if (text.includes("warning") || text.includes("enter") ||
      text.includes("exit") || text.includes("door")) return "warning";
  return "info";
}

function App() {
  const [trucks, setTrucks] = useState([]);
  const [alerts, setAlerts] = useState([]);
  const [shipmentRecords, setShipmentRecords] = useState([]);
  const [shipmentApiError, setShipmentApiError] = useState("");
  const [selectedTruckId, setSelectedTruckId] = useState(null);
  const [incidentTruckId, setIncidentTruckId] = useState("TRUCK_COOLING_DEMO");
  const [search, setSearch] = useState("");
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [lastUpdated, setLastUpdated] = useState(null);
  const [error, setError] = useState("");

  const fetchDashboardData = useCallback(async (manual = false) => {
    if (manual) setRefreshing(true);
    try {
      const [truckResponse, alertResponse, shipmentResponse] = await Promise.all([
        fetch(`${API}/api/v1/trucks`),
        fetch(`${API}/alerts`),
        fetch(`${API}/api/v1/shipments`).catch(() => null)
      ]);

      if (!truckResponse.ok) throw new Error("Truck API unavailable");

      const truckJson = await truckResponse.json();
      const alertJson = alertResponse.ok ? await alertResponse.json() : [];
      let shipmentJson = null;
      if (shipmentResponse?.ok) {
        shipmentJson = await shipmentResponse.json();
      }

      const truckList = Array.isArray(truckJson)
        ? truckJson
        : truckJson.trucks || truckJson.data || [];

      const alertList = Array.isArray(alertJson)
        ? alertJson
        : alertJson.alerts || alertJson.data || [];
      const shipmentList = Array.isArray(shipmentJson)
        ? shipmentJson
        : shipmentJson?.shipments || shipmentJson?.data || shipmentJson?.items || [];

      setTrucks(truckList);
      setAlerts(alertList);
      setShipmentRecords(shipmentList);
      setShipmentApiError(shipmentResponse?.ok
        ? ""
        : "Shipment lifecycle API unavailable; showing monitoring data only.");
      setLastUpdated(new Date());
      setError("");
    } catch (e) {
      setError("Backend connection unavailable. Check that FastAPI, Redis and Kafka are running.");
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, []);

  useEffect(() => {
    fetchDashboardData();
    const timer = setInterval(() => fetchDashboardData(), 5000);
    return () => clearInterval(timer);
  }, [fetchDashboardData]);

  const selectedTruck = trucks.find(
    t => getTruckId(t) === selectedTruckId
  ) || null;

  const temperatureReadings = trucks
    .map(getTemperature)
    .filter(Number.isFinite);

  const compliantCount = trucks.filter(
    t => getStatus(t) === "Compliant"
  ).length;

  const criticalTrucks = trucks.filter(
    t => getStatus(t) === "Critical"
  );

  const unknownCount = trucks.length - compliantCount - criticalTrucks.length;

  const averageTemp = temperatureReadings.length
    ? (temperatureReadings.reduce((a, b) => a + b, 0) /
       temperatureReadings.length).toFixed(1)
    : "--";

  const fuelValues = trucks
    .map(t => Number(t.fuel_level))
    .filter(Number.isFinite);

  const averageFuel = fuelValues.length
    ? (fuelValues.reduce((a, b) => a + b, 0) / fuelValues.length).toFixed(1)
    : "--";

  const compliancePercent = trucks.length
    ? Math.round((compliantCount / trucks.length) * 100)
    : 0;

  const visibleTrucks = trucks.filter(t =>
    `${getTruckId(t)} ${t.shipment_id || ""}`
      .toLowerCase().includes(search.toLowerCase())
  );

  const chartData = trucks.slice(0, 15).map((t, i) => ({
    name: getTruckId(t) || `Truck ${i + 1}`,
    temperature: Number(getTemperature(t)) || 0
  }));

  const shipments = useMemo(() => {
    const groups = {};
    trucks.forEach(t => {
      const id = t.shipment_id || "Shipment not assigned";
      if (!groups[id]) groups[id] = [];
      groups[id].push(t);
    });
    return Object.entries(groups).map(([id, members]) => {
      const temps = members.map(getTemperature).filter(Number.isFinite);
      const avg = temps.length
        ? (temps.reduce((a, b) => a + b, 0) / temps.length).toFixed(1)
        : "--";
      const hasCritical = members.some(t => getStatus(t) === "Critical");
      const shipmentRecord = shipmentRecords.find(record => getShipmentId(record) === id);
      return {
        id,
        count: members.length,
        averageTemp: avg,
        status: hasCritical ? "Attention required" : "Monitoring",
        lifecycleStatus: shipmentRecord
          ? getShipmentLifecycleStatus(shipmentRecord)
          : "UNKNOWN"
      };
    });
  }, [trucks, shipmentRecords]);

  const criticalAlerts = alerts.filter(
    a => getAlertSeverity(a) === "critical"
  );

  // Keep the incident timeline focused on temperature excursion/recovery events.
  const temperatureIncidentAlerts = useMemo(() => {
    return alerts
      .filter(a => {
        const type = String(getAlertTitle(a)).toLowerCase();
        return type.includes("temperature") ||
          type.includes("excursion") ||
          type.includes("cooling") ||
          type.includes("recovered");
      })
      .sort((a, b) => {
        const timeA = new Date(a.timestamp || a.created_at || a.event_time || 0).getTime();
        const timeB = new Date(b.timestamp || b.created_at || b.event_time || 0).getTime();
        return (Number.isFinite(timeA) ? timeA : 0) -
          (Number.isFinite(timeB) ? timeB : 0);
      });
  }, [alerts]);

  const incidentTruckIds = [...new Set(
    temperatureIncidentAlerts.map(a => a.truck_id).filter(Boolean)
  )];

  const activeIncidentTruckId = incidentTruckIds.includes(incidentTruckId)
    ? incidentTruckId
    : incidentTruckIds[0] || incidentTruckId;

  const selectedIncidentEvents = temperatureIncidentAlerts.filter(
    a => a.truck_id === activeIncidentTruckId
  );

  const lastIncidentEvent = selectedIncidentEvents[selectedIncidentEvents.length - 1];
  const incidentRecovered = Boolean(lastIncidentEvent &&
    getAlertTitle(lastIncidentEvent).toLowerCase().includes("recovered"));

  const getIncidentTemperatureValue = a => {
    const value = a.temperature_c ?? a.temperature ??
      a.current_temperature ?? a.observed_temperature;
    const numeric = Number(value);
    return value !== undefined && value !== null && Number.isFinite(numeric)
      ? numeric
      : null;
  };

  const formatDuration = milliseconds => {
    if (!Number.isFinite(milliseconds) || milliseconds < 0) return "Not available";
    const totalMinutes = Math.floor(milliseconds / 60000);
    const days = Math.floor(totalMinutes / 1440);
    const hours = Math.floor((totalMinutes % 1440) / 60);
    const minutes = totalMinutes % 60;
    if (days) return `${days}d ${hours}h ${minutes}m`;
    if (hours) return `${hours}h ${minutes}m`;
    return `${minutes}m`;
  };

  const incidentStartEvent = selectedIncidentEvents.find(a => {
    const type = getAlertTitle(a).toLowerCase();
    return type.includes("started") || type.includes("excursion");
  }) || selectedIncidentEvents[0];

  const recoveryEvent = [...selectedIncidentEvents].reverse().find(a =>
    getAlertTitle(a).toLowerCase().includes("recovered")
  );

  const incidentStartTime = incidentStartEvent
    ? new Date(incidentStartEvent.timestamp || incidentStartEvent.created_at || incidentStartEvent.event_time).getTime()
    : NaN;
  const recoveryTime = recoveryEvent
    ? new Date(recoveryEvent.timestamp || recoveryEvent.created_at || recoveryEvent.event_time).getTime()
    : NaN;
  const incidentEndTime = recoveryEvent && Number.isFinite(recoveryTime)
    ? recoveryTime
    : Date.now();
  const excursionDuration = Number.isFinite(incidentStartTime)
    ? formatDuration(incidentEndTime - incidentStartTime)
    : "Not available";

  const incidentTemperatures = selectedIncidentEvents
    .map(getIncidentTemperatureValue)
    .filter(value => value !== null);
  const peakTemperature = incidentTemperatures.length
    ? `${Math.max(...incidentTemperatures).toFixed(1)}°C`
    : "Not available";

  const getIncidentTemperature = a => {
    const value = a.temperature_c ?? a.temperature ??
      a.current_temperature ?? a.observed_temperature;
    const numeric = Number(value);
    return value !== undefined && value !== null && Number.isFinite(numeric)
      ? `${numeric.toFixed(1)}°C`
      : "Temperature recorded";
  };

  const getIncidentDescription = a => {
    const type = getAlertTitle(a).toLowerCase();
    if (type.includes("recovered")) return "Temperature returned to the permitted range.";
    if (type.includes("sustained")) return "Temperature excursion remained above/below the permitted range.";
    if (type.includes("started") || type.includes("excursion")) return "Temperature moved outside the permitted 2°C–8°C range.";
    return a.message || "Temperature-related event received from the alert service.";
  };

  const formatTime = value => {
    if (!value) return "Time unavailable";
    const d = new Date(value);
    return Number.isNaN(d.getTime()) ? String(value) : d.toLocaleString();
  };

  const selectTruck = id => setSelectedTruckId(id);

  return (
    <div className="dashboard">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-icon"><Truck size={25} /></div>
          <div>
            <h2>FleetSense</h2>
            <span>PHARMA LOGISTICS</span>
          </div>
        </div>

        <div className="nav-label">WORKSPACE</div>
        <div className="nav-item active"><Activity size={18} /> Control Tower</div>
        <div className="nav-item"><Truck size={18} /> Fleet Monitoring</div>
        <div className="nav-item"><Package size={18} /> Shipments</div>
        <div className="nav-item"><AlertTriangle size={18} /> Alerts</div>
        <div className="nav-item"><MapPin size={18} /> Route Tracking</div>

        <div className="sidebar-bottom">
          <div className="system-status">
            <span className="status-dot"></span>
            <div>
              <strong>Dashboard Connected</strong>
              <small>Refreshing every 5 seconds</small>
            </div>
          </div>
          <small>FleetSense · Hackathon Edition</small>
        </div>
      </aside>

      <main className="main-content">
        <header className="topbar">
          <div>
            <div className="breadcrumb">Workspace / Overview</div>
            <h1>Control Tower</h1>
            <p>Real-time pharmaceutical cold-chain intelligence</p>
          </div>
          <div className="top-actions">
            <div className="live-pill">
              <span className="status-dot"></span> LIVE
            </div>
            <button
              className="refresh-btn"
              onClick={() => fetchDashboardData(true)}
              disabled={refreshing}
            >
              <RefreshCw size={16} className={refreshing ? "spin" : ""} />
              {refreshing ? "Refreshing" : "Refresh"}
            </button>
          </div>
        </header>

        {error && <div className="error-banner"><WifiOff size={17} /> {error}</div>}

        {criticalTrucks.length > 0 && (
          <section className="critical-banner">
            <AlertTriangle size={23} />
            <div>
              <strong>Temperature excursion detected</strong>
              <p>
                {criticalTrucks.length} truck(s) currently outside the
                permitted 2°C–8°C range:{" "}
                {criticalTrucks.map(getTruckId).join(", ")}
              </p>
            </div>
            <button onClick={() => selectTruck(getTruckId(criticalTrucks[0]))}>
              View truck
            </button>
          </section>
        )}

        <section className="welcome-row">
          <div>
            <h2>Fleet Overview</h2>
            <p>Live telemetry and cold-chain condition monitoring.</p>
          </div>
          <span className="updated-label">
            <Wifi size={13} /> Last updated:{" "}
            {lastUpdated ? lastUpdated.toLocaleTimeString() : "Loading..."}
          </span>
        </section>

        <section className="stats-grid">
          <StatCard icon={<Truck />} label="Reporting Trucks"
            value={loading ? "..." : trucks.length}
            note="Vehicles with latest stored telemetry" color="blue" />
          <StatCard icon={<Thermometer />} label="Average Temperature"
            value={`${averageTemp}${averageTemp === "--" ? "" : "°C"}`}
            note="Cold-chain target: 2°C–8°C" color="purple" />
          <StatCard icon={<ShieldCheck />} label="Temperature Compliance"
            value={trucks.length ? `${compliantCount}/${trucks.length}` : "--"}
            note={trucks.length ? `${compliancePercent}% compliant` : "Awaiting telemetry"}
            color="green" />
          <StatCard icon={<AlertTriangle />} label="Temperature Excursions"
            value={criticalTrucks.length}
            note={`${unknownCount} truck(s) with unknown temperature`}
            color="red" />
          <StatCard icon={<Fuel />} label="Average Fuel"
            value={`${averageFuel}${averageFuel === "--" ? "" : "%"}`}
            note="Across trucks with fuel readings" color="orange" />
          <StatCard icon={<Activity />} label="Stored Alerts"
            value={alerts.length}
            note={`${criticalAlerts.length} classified as critical`}
            color="pink" />
        </section>

        <section className="content-grid">
          <div className="panel map-panel">
            <div className="panel-header">
              <div>
                <h3><MapPin size={18} /> Live Fleet Map</h3>
                <p>Select a marker to inspect a truck</p>
              </div>
              <span className="small-tag">{trucks.length} trucks</span>
            </div>
            <div className="map-container">
              <MapContainer
                center={[19.076, 72.8777]}
                zoom={8}
                scrollWheelZoom
                style={{ height: "100%", width: "100%" }}
              >
                <TileLayer
                  attribution='&copy; OpenStreetMap contributors'
                  url="https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"
                />
                {trucks.map(t => {
                  const lat = Number(t.latitude);
                  const lng = Number(t.longitude);
                  if (!Number.isFinite(lat) || !Number.isFinite(lng)) return null;
                  const safe = getStatus(t) === "Compliant";
                  const selected = getTruckId(t) === selectedTruckId;
                  return (
                    <CircleMarker
                      key={getTruckId(t)}
                      center={[lat, lng]}
                      radius={selected ? 12 : 8}
                      eventHandlers={{
                        click: () => selectTruck(getTruckId(t))
                      }}
                      pathOptions={{
                        color: selected ? "#243f91" : safe ? "#16a36a" : "#e5484d",
                        fillColor: safe ? "#16a36a" : "#e5484d",
                        fillOpacity: 0.9,
                        weight: selected ? 4 : 2
                      }}
                    >
                      <Popup>
                        <strong>{getTruckId(t)}</strong><br />
                        Shipment: {t.shipment_id || "--"}<br />
                        Temperature: {t.temperature_c ?? "--"}°C<br />
                        Speed: {t.speed_kmph ?? "--"} km/h<br />
                        Fuel: {t.fuel_level ?? "--"}%
                        <br />
                        <button onClick={() => selectTruck(getTruckId(t))}>
                          View details
                        </button>
                      </Popup>
                    </CircleMarker>
                  );
                })}
              </MapContainer>
            </div>
            <div className="map-legend">
              <span><i className="green-dot"></i> Compliant</span>
              <span><i className="red-dot"></i> Temperature excursion</span>
              <span><i className="blue-dot"></i> Selected truck</span>
            </div>
          </div>

          <div className="panel chart-panel">
            <div className="panel-header">
              <div>
                <h3><Thermometer size={18} /> Truck Temperatures</h3>
                <p>Latest available reading by vehicle</p>
              </div>
              <span className="small-tag">°C</span>
            </div>
            <div className="chart-container">
              <ResponsiveContainer width="100%" height="100%">
                <AreaChart data={chartData}>
                  <defs>
                    <linearGradient id="tempGradient" x1="0" y1="0" x2="0" y2="1">
                      <stop offset="5%" stopColor="#6475ed" stopOpacity={0.3} />
                      <stop offset="95%" stopColor="#6475ed" stopOpacity={0} />
                    </linearGradient>
                  </defs>
                  <CartesianGrid strokeDasharray="3 3" stroke="#e9edf3" />
                  <XAxis dataKey="name" tick={false} />
                  <YAxis />
                  <Tooltip />
                  <Area type="monotone" dataKey="temperature"
                    stroke="#6475ed" fill="url(#tempGradient)" strokeWidth={2} />
                </AreaChart>
              </ResponsiveContainer>
            </div>
            <div className="chart-note">
              <span className="green-dot"></span> Permitted range: 2°C–8°C
            </div>
          </div>
        </section>

        <section className="bottom-grid">
          <div className="panel table-panel">
            <div className="panel-header">
              <div>
                <h3><Truck size={18} /> Fleet Status</h3>
                <p>Click a truck to open its details</p>
              </div>
            </div>
            <div className="search-box">
              <Search size={15} />
              <input value={search} onChange={e => setSearch(e.target.value)}
                placeholder="Search truck or shipment..." />
            </div>
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>TRUCK ID</th><th>SHIPMENT</th><th>TEMP.</th>
                    <th>SPEED</th><th>FUEL</th><th>STATUS</th>
                  </tr>
                </thead>
                <tbody>
                  {visibleTrucks.map(t => {
                    const status = getStatus(t);
                    return (
                      <tr key={getTruckId(t)}
                        className={selectedTruckId === getTruckId(t) ? "selected-row" : ""}
                        onClick={() => selectTruck(getTruckId(t))}>
                        <td className="truck-name">{getTruckId(t)}</td>
                        <td>{t.shipment_id || "--"}</td>
                        <td>{Number.isFinite(getTemperature(t)) ? `${getTemperature(t)}°C` : "--"}</td>
                        <td>{t.speed_kmph ?? "--"} km/h</td>
                        <td>{t.fuel_level ?? "--"}%</td>
                        <td><span className={`status-badge ${status.toLowerCase()}`}>
                          {status}
                        </span></td>
                      </tr>
                    );
                  })}
                  {!visibleTrucks.length && (
                    <tr><td colSpan="6">No matching trucks found.</td></tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>

          <div className="panel alerts-panel">
            <div className="panel-header">
              <div>
                <h3><AlertTriangle size={18} /> Recent Alerts</h3>
                <p>Events received from the alert service</p>
              </div>
              <span className="small-tag">{alerts.length} records</span>
            </div>
            <div className="alerts-list">
              {alerts.slice(0, 8).map((a, index) => {
                const severity = getAlertSeverity(a);
                return (
                  <div className="alert-item" key={a.event_id || index}>
                    <div className={`alert-icon ${severity}`}>
                      <AlertTriangle size={17} />
                    </div>
                    <div className="alert-details">
                      <strong>{getAlertTitle(a)}</strong>
                      <span>{a.truck_id || "Unknown truck"} · {a.shipment_id || "No shipment ID"}</span>
                      <small>{formatTime(a.timestamp)}</small>
                    </div>
                    <span className={`severity-label ${severity}`}>{severity}</span>
                  </div>
                );
              })}
              {!alerts.length && (
                <div className="empty-alerts">No alert records returned by the backend.</div>
              )}
            </div>
          </div>
        </section>

        <section className="panel incident-panel">
          <div className="panel-header incident-panel-header">
            <div>
              <h3><Thermometer size={18} /> Cold-Chain Incident Timeline</h3>
              <p>Temperature excursion and recovery events stored by the alert service</p>
            </div>
            <div className="incident-controls">
              <span className={`status-badge ${incidentRecovered ? "safe" : selectedIncidentEvents.length ? "critical" : "unknown"}`}>
                {incidentRecovered ? "Recovered" : selectedIncidentEvents.length ? "Incident detected" : "No incident"}
              </span>
              {incidentTruckIds.length > 0 && (
                <select
                  aria-label="Choose truck for incident timeline"
                  value={activeIncidentTruckId}
                  onChange={e => setIncidentTruckId(e.target.value)}
                >
                  {incidentTruckIds.map(id => <option key={id} value={id}>{id}</option>)}
                </select>
              )}
            </div>
          </div>

          <div className="incident-summary">
            <div>
              <span className="incident-summary-label">TRUCK</span>
              <strong>{activeIncidentTruckId || "No truck selected"}</strong>
            </div>
            <div>
              <span className="incident-summary-label">EVENTS</span>
              <strong>{selectedIncidentEvents.length}</strong>
            </div>
            <div>
              <span className="incident-summary-label">SAFE RANGE</span>
              <strong>2°C–8°C</strong>
            </div>
          </div>

          {selectedIncidentEvents.length > 0 && (
            <div className="incident-details-grid">
              <div className="incident-detail-card">
                <span>EXCURSION DURATION</span>
                <strong>{excursionDuration}</strong>
                <small>{incidentRecovered ? "Start to recovery" : "Elapsed since incident start"}</small>
              </div>
              <div className="incident-detail-card">
                <span>PEAK RECORDED TEMPERATURE</span>
                <strong className="peak-temperature">{peakTemperature}</strong>
                <small>Highest temperature in returned incident events</small>
              </div>
              <div className="incident-detail-card">
                <span>RECOVERY TIME</span>
                <strong>{recoveryEvent ? formatTime(recoveryEvent.timestamp || recoveryEvent.created_at || recoveryEvent.event_time) : "Not recovered"}</strong>
                <small>{recoveryEvent ? "Recorded recovery event" : "Awaiting recovery event"}</small>
              </div>
            </div>
          )}

          {selectedIncidentEvents.length > 0 ? (
            <div className="incident-timeline">
              {selectedIncidentEvents.map((event, index) => {
                const title = getAlertTitle(event);
                const recovered = title.toLowerCase().includes("recovered");
                const sustained = title.toLowerCase().includes("sustained");
                const eventClass = recovered ? "recovered" : "excursion";
                return (
                  <div className="incident-event" key={event.event_id || `${title}-${index}`}>
                    <div className={`incident-marker ${eventClass}`}>
                      {recovered ? <ShieldCheck size={17} /> : <AlertTriangle size={17} />}
                    </div>
                    <div className="incident-event-content">
                      <div className="incident-event-topline">
                        <strong>{title.replaceAll("_", " ")}</strong>
                        <span className={`severity-label ${recovered ? "recovered-label" : "critical"}`}>
                          {recovered ? "RECOVERY" : sustained ? "SUSTAINED" : "EXCURSION"}
                        </span>
                      </div>
                      <p>{getIncidentDescription(event)}</p>
                      <div className="incident-event-meta">
                        <strong className={recovered ? "recovery-temperature" : "excursion-temperature"}>
                          {getIncidentTemperature(event)}
                        </strong>
                        <span><Clock size={12} /> {formatTime(event.timestamp || event.created_at || event.event_time)}</span>
                      </div>
                    </div>
                  </div>
                );
              })}
            </div>
          ) : (
            <div className="incident-empty">
              <Thermometer size={22} />
              <strong>No temperature incident events found</strong>
              <span>Temperature excursion and recovery events will appear here when stored by the alert service.</span>
            </div>
          )}
          <p className="data-note">
            Timeline is built from stored alert records. It shows only events returned by the current /alerts API.
          </p>
        </section>

        <section className="panel shipment-panel">
          <div className="panel-header">
            <div>
              <h3><Package size={18} /> Shipment Overview</h3>
              <p>Shipment IDs grouped from current truck telemetry</p>
            </div>
            <span className="small-tag">{shipments.length} shipments represented</span>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr><th>SHIPMENT ID</th><th>REPORTING TRUCKS</th>
                  <th>AVERAGE TEMPERATURE</th><th>DELIVERY STATUS</th>
                  <th>MONITORING STATUS</th></tr>
              </thead>
              <tbody>
                {shipments.map(s => (
                  <tr key={s.id}>
                    <td className="truck-name">{s.id}</td>
                    <td>{s.count}</td>
                    <td>{s.averageTemp === "--" ? "--" : `${s.averageTemp}°C`}</td>
                    <td><span className={`status-badge shipment-${s.lifecycleStatus.toLowerCase()}`}>
                      {s.lifecycleStatus.replaceAll("_", " ")}
                    </span></td>
                    <td><span className={`status-badge ${s.status === "Monitoring" ? "safe" : "danger"}`}>
                      {s.status}
                    </span></td>
                  </tr>
                ))}
                {!shipments.length && <tr><td colSpan="5">Waiting for shipment telemetry...</td></tr>}
              </tbody>
            </table>
          </div>
          <p className="data-note">
            Delivery status is fetched from the shipment lifecycle API. Monitoring status is calculated
            separately from current truck temperature readings.
            {shipmentApiError ? ` ${shipmentApiError}` : ` ${shipmentRecords.length} shipment records received from the backend.`}
          </p>
        </section>

        {selectedTruck && (
          <div className="detail-backdrop" onClick={() => setSelectedTruckId(null)}>
            <aside className="detail-panel" onClick={e => e.stopPropagation()}>
              <div className="detail-header">
                <div>
                  <span className="detail-eyebrow">VEHICLE DETAILS</span>
                  <h2>{getTruckId(selectedTruck)}</h2>
                </div>
                <button className="close-btn" onClick={() => setSelectedTruckId(null)}>
                  <X size={20} />
                </button>
              </div>
              <div className="detail-status">
                <span className={`status-badge ${getStatus(selectedTruck).toLowerCase()}`}>
                  {getStatus(selectedTruck)}
                </span>
                <span>Cold-chain range: 2°C–8°C</span>
              </div>
              <div className="detail-grid">
                <Detail label="Temperature" value={`${selectedTruck.temperature_c ?? "--"}°C`} icon={<Thermometer />} />
                <Detail label="Fuel level" value={`${selectedTruck.fuel_level ?? "--"}%`} icon={<Fuel />} />
                <Detail label="Speed" value={`${selectedTruck.speed_kmph ?? "--"} km/h`} icon={<Activity />} />
                <Detail label="Humidity" value={`${selectedTruck.humidity ?? "--"}%`} icon={<Activity />} />
              </div>
              <div className="detail-section">
                <h3><Package size={17} /> Shipment</h3>
                <p>{selectedTruck.shipment_id || "Not assigned"}</p>
              </div>
              <div className="detail-section">
                <h3><Navigation size={17} /> GPS coordinates</h3>
                <p>{selectedTruck.latitude ?? "--"}, {selectedTruck.longitude ?? "--"}</p>
              </div>
              <div className="detail-section">
                <h3><Activity size={17} /> Engine status</h3>
                <p>{selectedTruck.engine_status || "Not reported"}</p>
              </div>
              <div className="detail-section">
                <h3><Clock size={17} /> Last telemetry timestamp</h3>
                <p>{formatTime(selectedTruck.timestamp)}</p>
              </div>
              <p className="detail-footnote">
                Details are based on the latest truck record returned by the backend.
              </p>
            </aside>
          </div>
        )}

        <footer>
          <span>FleetSense Control Tower</span>
          <span>Cold-chain monitoring · 2°C to 8°C</span>
        </footer>
      </main>
    </div>
  );
}

function StatCard({ icon, label, value, note, color }) {
  return (
    <div className="stat-card">
      <div className={`stat-icon ${color}`}>{icon}</div>
      <div className="stat-label">{label}</div>
      <div className="stat-value">{value}</div>
      <div className="stat-note">{note}</div>
    </div>
  );
}

function Detail({ label, value, icon }) {
  return (
    <div className="detail-metric">
      <div className="detail-metric-icon">{icon}</div>
      <span>{label}</span>
      <strong>{value}</strong>
    </div>
  );
}

export default App;
