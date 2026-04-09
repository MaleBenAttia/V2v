import json
import time
import sys
import threading
import os
from datetime import datetime
from collections import deque
from flask import Flask, render_template, request, jsonify, Response, send_file
import paho.mqtt.client as mqtt
from influxdb import InfluxDBClient
import io

app = Flask(__name__)

# ============================================
# Configuration Files
# ============================================
ROAD_CONDITIONS_FILE = "road_conditions.json"

# ============================================
# Configuration MQTT
# ============================================
MQTT_BROKER = "10.41.111.2"
MQTT_PORT = 1883

# Topics écoutés par le robot
TOPIC_DEMANDE = "V2V/Demande"
TOPIC_A = "V2V/A"
TOPIC_B = "V2V/B"
TOPIC_C = "V2V/C"
TOPIC_D = "V2V/D"
TOPIC_E = "V2V/E"
TOPIC_F = "V2V/F"
TOPIC_G = "V2V/G"

# Topics publiés par le robot
TOPIC_ETAS = "V2V/etas"
TOPIC_ENERGIE = "V2V/niveuax_dergie"
TOPIC_LUMIERE = "V2V/lumaire"
TOPIC_ACCEL = "V2V/acselleration"
TOPIC_ID = "V2V/ID"

MQTT_SUBSCRIBE_TOPICS = [
    TOPIC_DEMANDE,
    TOPIC_ETAS,
    TOPIC_ENERGIE,
    TOPIC_LUMIERE,
    TOPIC_ACCEL,
    TOPIC_ID
]

# ============================================
# Configuration InfluxDB
# ============================================
INFLUXDB_HOST = "10.41.111.223"
INFLUXDB_PORT = 8086
INFLUXDB_DB = "v2x_telemetry"

print("=== Démarrage du serveur V2X ===")
print(f"MQTT Broker: {MQTT_BROKER}:{MQTT_PORT}")
print(f"InfluxDB: {INFLUXDB_HOST}:{INFLUXDB_PORT} / {INFLUXDB_DB}")

try:
    influx_client = InfluxDBClient(host=INFLUXDB_HOST, port=INFLUXDB_PORT, database=INFLUXDB_DB)
    influx_client.create_database(INFLUXDB_DB)
    print("✅ Connexion InfluxDB établie")
except Exception as e:
    print(f"❌ Échec connexion InfluxDB: {e}")
    influx_client = None

# ============================================
# État global avec synchronisation thread-safe
# ============================================
class TelemetryBuffer:
    def __init__(self):
        self.lock = threading.RLock()
        self.telemetry = {}
        self.change_counter = 0
        self.message_queue = deque(maxlen=100)
        self.mqtt_connected = False
        self.demand_status = 0
        self.recording_active = False
        self.current_run_id = None
        
    def update(self, key, value):
        with self.lock:
            self.telemetry[key] = value
            self.change_counter += 1
            
    def get_telemetry(self):
        with self.lock:
            return dict(self.telemetry)
    
    def add_message(self, msg_type, data):
        with self.lock:
            self.message_queue.append({
                'type': msg_type,
                'data': data,
                'timestamp': datetime.utcnow().isoformat(),
                'counter': self.change_counter
            })
    
    def get_messages_since(self, counter):
        with self.lock:
            return [m for m in self.message_queue if m['counter'] > counter]

telemetry_buffer = TelemetryBuffer()

# ============================================
# Road Conditions Management
# ============================================
default_road_conditions = {
    "n1_n4": 0.0, "n1_n3": 0.0, "n4_n7": 0.0, "n3_n8": 0.0,
    "n7_n8": 0.0, "n8_n9": 0.0, "n9_n6": 0.0, "n6_n2": 0.0, "n7_n2": 0.0,
    "datetime": ""
}
current_road_conditions = default_road_conditions.copy()

def load_road_conditions():
    global current_road_conditions
    if os.path.exists(ROAD_CONDITIONS_FILE):
        try:
            with open(ROAD_CONDITIONS_FILE, 'r') as f:
                current_road_conditions = json.load(f)
            print(f"✅ Conditions routières chargées depuis {ROAD_CONDITIONS_FILE}")
        except Exception as e:
            print(f"⚠️ Erreur chargement conditions routières: {e}")
    else:
        print("ℹ️ Fichier conditions inexistant, utilisation des valeurs par défaut.")

def save_road_conditions(data):
    global current_road_conditions
    try:
        with open(ROAD_CONDITIONS_FILE, 'w') as f:
            json.dump(data, f, indent=4)
        current_road_conditions = data
        print(f"✅ Conditions routières sauvegardées dans {ROAD_CONDITIONS_FILE}")
        return True
    except Exception as e:
        print(f"❌ Erreur sauvegarde conditions: {e}")
        return False

# ============================================
# RL Path Optimization (Updated Implementation)
# ============================================
def get_path_from_RL(start, end, road_conditions):
    """
    Calculates the optimal path based on road incident levels (0.0 - 1.0).
    It evaluates the three pre-defined paths and selects the one with the lowest cost.
    """
    # 1. Define the three possible paths (Lists of nodes)
    # Note: Currently hardcoded for the 1 -> 2 scenario.
    paths = {
        "short":  [1, 4, 7, 2],        # Edges: 1-4, 4-7, 7-2
        "middle": [1, 3, 8, 9, 6, 2],  # Edges: 1-3, 3-8, 8-9, 9-6, 6-2
        "long":   [1, 4, 7, 8, 9, 6, 2] # Edges: 1-4, 4-7, 7-8, 8-9, 9-6, 6-2
    }

    # 2. Helper to get the incident level for a specific edge
    def get_incident_level(u, v):
        # The JSON keys are stored as "n1_n4" (lowercase, underscore)
        key1 = f"n{u}_n{v}"
        key2 = f"n{v}_n{u}"
        
        # Try to get the value. If key missing, default to 0.0.
        # We also handle non-numeric keys (like 'datetime') by defaulting to 0.0.
        val = road_conditions.get(key1, road_conditions.get(key2, 0.0))
        
        try:
            return float(val)
        except (ValueError, TypeError):
            return 0.0

    best_path_nodes = paths["short"] # Default fallback
    min_cost = float('inf')

    # 3. Evaluate cost for each path
    print(f"--- Recherche de chemin RL (Start: {start}, End: {end}) ---")
    
    for name, nodes in paths.items():
        current_cost = 0.0
        
        # Calculate sum of incidents for edges in this path
        for i in range(len(nodes) - 1):
            u = nodes[i]
            v = nodes[i+1]
            inc = get_incident_level(u, v)
            
            # Logic: If incident is 1.0, road is considered blocked -> huge penalty
            if inc >= 1.0:
                current_cost += 1000.0 
            else:
                current_cost += inc
                
        print(f"  Chemin '{name}': Coût={current_cost:.2f} | Nœuds={nodes}")

        # Select path with minimum cost
        if current_cost < min_cost:
            min_cost = current_cost
            best_path_nodes = nodes

    # 4. Convert Node Path to Robot Variables (A, B, C, D, E, F, G)
    # The robot variables represent the target nodes. 
    # We exclude the 'start' node (index 0).
    # Example: Path [1, 4, 7, 2] -> A=4, B=7, C=2
    route = best_path_nodes[1:]
    
    # Pad with zeros to ensure we always return 7 variables
    while len(route) < 7:
        route.append(0)
        
    A, B, C, D, E, F, G = route[:7]
    
    print(f"✅ Chemin optimal choisi: {best_path_nodes}")
    print(f"📤 Publication MQTT -> A={A}, B={B}, C={C}, D={D}, E={E}, F={F}, G={G}")
    print("-" * 40)
    
    return A, B, C, D, E, F, G

# ============================================
# Gestion MQTT
# ============================================
mqtt_client = None

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        telemetry_buffer.mqtt_connected = True
        print(f"✅ Connecté au broker MQTT {MQTT_BROKER}:{MQTT_PORT}")
        for topic in MQTT_SUBSCRIBE_TOPICS:
            client.subscribe(topic)
    else:
        telemetry_buffer.mqtt_connected = False
        print(f"❌ Erreur MQTT: code {rc}")

def on_message(client, userdata, msg):
    try:
        payload = msg.payload.decode('utf-8')
        topic = msg.topic
        
        if topic == TOPIC_DEMANDE:
            demand_val = int(payload)
            telemetry_buffer.update("demand_echo", demand_val)
            if demand_val == 0:
                with telemetry_buffer.lock:
                    telemetry_buffer.demand_status = 0
                print(f"📩 Robot confirmé arrivée → Demande = 0")
        elif topic == TOPIC_ETAS:
            telemetry_buffer.update("state", int(payload))
        elif topic == TOPIC_ENERGIE:
            telemetry_buffer.update("battery", int(payload))
        elif topic == TOPIC_LUMIERE:
            telemetry_buffer.update("light", int(payload))
        elif topic == TOPIC_ACCEL:
            telemetry_buffer.update("acceleration", float(payload))
        elif topic == TOPIC_ID:
            telemetry_buffer.update("vehicle_id", payload)
        
        if telemetry_buffer.recording_active and telemetry_buffer.current_run_id and influx_client:
            current_telemetry = telemetry_buffer.get_telemetry()
            point = {
                "measurement": "v2x_telemetry",
                "tags": {
                    "run_id": str(telemetry_buffer.current_run_id),
                    "vehicle_id": current_telemetry.get("vehicle_id", "unknown")
                },
                "time": datetime.utcnow().isoformat(),
                "fields": {
                    "battery": current_telemetry.get("battery"),
                    "light": current_telemetry.get("light"),
                    "acceleration": current_telemetry.get("acceleration"),
                    "state": current_telemetry.get("state")
                }
            }
            point["fields"] = {k: v for k, v in point["fields"].items() if v is not None}
            if point["fields"]:
                try:
                    influx_client.write_points([point])
                except Exception as e:
                    print(f"❌ Erreur écriture InfluxDB: {e}")
                    
        telemetry_buffer.add_message('telemetry_update', {'topic': topic, 'value': payload})
        
    except Exception as e:
        print(f"❌ Erreur traitement message MQTT: {e}")

def start_mqtt():
    global mqtt_client
    mqtt_client = mqtt.Client(client_id="V2X_Backend")
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    
    try:
        mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
        mqtt_client.loop_start()
    except Exception as e:
        print(f"❌ Échec connexion MQTT: {e}")

def publish_path(A, B, C, D, E, F, G):
    if mqtt_client and telemetry_buffer.mqtt_connected:
        mqtt_client.publish(TOPIC_A, str(A))
        mqtt_client.publish(TOPIC_B, str(B))
        mqtt_client.publish(TOPIC_C, str(C))
        mqtt_client.publish(TOPIC_D, str(D))
        mqtt_client.publish(TOPIC_E, str(E))
        mqtt_client.publish(TOPIC_F, str(F))
        mqtt_client.publish(TOPIC_G, str(G))

def publish_demand(value):
    if mqtt_client and telemetry_buffer.mqtt_connected:
        print(f"📤 Publication Demande = {value}")
        mqtt_client.publish(TOPIC_DEMANDE, str(value))

# ============================================
# Routes Flask
# ============================================
@app.route('/')
def index():
    return render_template('command.html')

@app.route('/dashboard')
def dashboard():
    return render_template('dashboard.html')

@app.route('/road_conditions')
def road_conditions():
    return render_template('road_conditions.html')

@app.route('/api/status')
def get_status():
    return jsonify({
        "telemetry": telemetry_buffer.get_telemetry(),
        "demand_status": telemetry_buffer.demand_status,
        "mqtt_connected": telemetry_buffer.mqtt_connected,
        "timestamp": datetime.utcnow().isoformat()
    })

@app.route('/api/set_road_conditions', methods=['POST'])
def set_road_conditions():
    data = request.get_json()
    success = save_road_conditions(data)
    if success:
        return jsonify({"status": "saved"})
    else:
        return jsonify({"error": "Failed to save conditions"}), 500

@app.route('/api/set_path', methods=['POST'])
def set_path():
    if telemetry_buffer.demand_status == 1:
        return jsonify({"error": "Une mission est déjà active."}), 403
    if not telemetry_buffer.mqtt_connected:
        return jsonify({"error": "Connexion MQTT perdue."}), 503

    data = request.get_json()
    start = data.get('start', 1)
    end = data.get('end', 2)
    
    try:
        # 1. Call RL function with current road conditions
        A_val, B_val, C_val, D_val, E_val, F_val, G_val = get_path_from_RL(
            start, end, current_road_conditions
        )
        
        # 2. Publish Path
        publish_path(A_val, B_val, C_val, D_val, E_val, F_val, G_val)
        time.sleep(0.05)
        
        # 3. Publish Demand
        publish_demand(1)
        time.sleep(0.05)
        
        with telemetry_buffer.lock:
            telemetry_buffer.demand_status = 1
        
        return jsonify({
            "status": "ok",
            "path": {"A": A_val, "B": B_val, "C": C_val, "D": D_val, "E": E_val, "F": F_val, "G": G_val},
            "demand": 1
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/reset_robot', methods=['POST'])
def reset_robot():
    try:
        publish_demand(0)
        time.sleep(0.05)
        publish_path(0, 0, 0, 0, 0, 0, 0)
        time.sleep(0.05)
        with telemetry_buffer.lock:
            telemetry_buffer.demand_status = 0
        return jsonify({"status": "reset_done", "demand": 0})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/start_recording', methods=['POST'])
def start_recording():
    data = request.get_json()
    run_id = data.get('run_id')
    if run_id is None: return jsonify({"error": "run_id requis"}), 400
    with telemetry_buffer.lock:
        telemetry_buffer.current_run_id = run_id
        telemetry_buffer.recording_active = True
    return jsonify({"status": "recording_started", "run_id": run_id})

@app.route('/api/stop_recording', methods=['POST'])
def stop_recording():
    with telemetry_buffer.lock:
        telemetry_buffer.recording_active = False
    return jsonify({"status": "recording_stopped"})

@app.route('/api/export', methods=['POST'])
def export_data():
    data = request.get_json()
    run_id = data.get('run_id')
    if not run_id: return jsonify({"error": "run_id requis"}), 400
    if not influx_client: return jsonify({"error": "InfluxDB non connecté"}), 500

    query = f"SELECT * FROM v2x_telemetry WHERE run_id = '{run_id}' ORDER BY time ASC"
    try:
        result = influx_client.query(query)
        points = list(result.get_points())
        if not points: return jsonify({"error": "Aucune donnée"}), 404

        output = io.StringIO()
        output.write("timestamp,battery,light,acceleration,state,vehicle_id\n")
        for p in points:
            ts = p.get('time')
            output.write(f"{ts},{p.get('battery')},{p.get('light')},{p.get('acceleration')},{p.get('state')},{p.get('vehicle_id')}\n")
        output.seek(0)
        return send_file(io.BytesIO(output.getvalue().encode()), as_attachment=True,
                         download_name=f"run_{run_id}.csv", mimetype="text/csv")
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/reset_db', methods=['POST'])
def reset_db():
    if not influx_client: return jsonify({"error": "InfluxDB non connecté"}), 500
    try:
        influx_client.query('DROP MEASUREMENT v2x_telemetry')
        return jsonify({"status": "db_reset"})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/stream')
def stream():
    def event_stream():
        last_counter = -1
        timeout_count = 0
        while True:
            try:
                current_telemetry = telemetry_buffer.get_telemetry()
                if telemetry_buffer.change_counter != last_counter:
                    data = {
                        "telemetry": current_telemetry,
                        "recording": telemetry_buffer.recording_active,
                        "run_id": telemetry_buffer.current_run_id,
                        "demand_status": telemetry_buffer.demand_status,
                        "mqtt_connected": telemetry_buffer.mqtt_connected,
                        "timestamp": datetime.utcnow().isoformat()
                    }
                    yield f"data: {json.dumps(data)}\n\n"
                    last_counter = telemetry_buffer.change_counter
                    timeout_count = 0
                else:
                    timeout_count += 1
                if timeout_count > 100:
                    yield f"data: {json.dumps({'type': 'heartbeat'})}\n\n"
                    timeout_count = 0
                time.sleep(0.05)
            except GeneratorExit: break
            except Exception as e: time.sleep(0.1)
    return Response(event_stream(), mimetype="text/event-stream")

if __name__ == '__main__':
    load_road_conditions() # Load road conditions on startup
    start_mqtt()
    print("🚀 Serveur prêt sur http://0.0.0.0:5000")
    app.run(host='0.0.0.0', port=5000, debug=False, threaded=True)
