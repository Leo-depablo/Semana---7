import threading
import json
import socket
import time
from flask import Flask
from flask_socketio import SocketIO
from queue import PriorityQueue

app = Flask(__name__)
socketio = SocketIO(app, cors_allowed_origins="*")

broker = PriorityQueue()
stats = {"INFO": 0, "CRIT": 0, "TOTAL": 0, "LATENCIA_PROM": 0}
ultima_alerta_time = 0 

def receptor_tcp():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(('127.0.0.1', 5555))
        s.listen(5)
        while True:
            conn, _ = s.accept()
            with conn:
                buffer = ""
                while True:
                    try:
                        data = conn.recv(4096).decode('utf-8')
                        if not data: break
                        buffer += data
                        while "\n" in buffer:
                            line, buffer = buffer.split("\n", 1)
                            if line.strip():
                                log = json.loads(line)
                                broker.put((log['priority'], log))
                    except: break

def motor_procesamiento():
    global stats, ultima_alerta_time
    total_latencia = 0
    conteo_latencia = 0

    while True:
        try:
            prio, log = broker.get(timeout=1)
            stats["TOTAL"] += 1
            
            # CÁLCULO DE LATENCIA EN TIEMPO REAL
            latencia = (time.time() - log['timestamp']) * 1000
            total_latencia += latencia
            conteo_latencia += 1
            stats["LATENCIA_PROM"] = round(total_latencia / conteo_latencia, 2)

            if prio == 0:
                stats["CRIT"] += 1
                ultima_alerta_time = time.time()
                delay = 0.02 # Prioridad crítica: Procesamiento inmediato
            else:
                stats["INFO"] += 1
                delay = 0.15 # Prioridad baja: Throttling controlado

            # Lógica de Semáforo Dinámico
            ahora = time.time()
            dif = ahora - ultima_alerta_time
            if dif < 3: semaforo = "rojo"
            elif dif < 8: semaforo = "amarillo"
            else: semaforo = "verde"

            time.sleep(delay)

            socketio.emit('update_stats', {
                'stats': stats,
                'semaforo': semaforo,
                'latencia_actual': round(latencia, 2),
                'log_entry': {
                    'tipo': "🚨 CRIT" if prio == 0 else "ℹ️ INFO",
                    'prio': prio,
                    'origen': log.get('source', 'UNIBE-SRV'),
                    'time': time.strftime("%H:%M:%S")
                },
                'buffer': broker.qsize()
            })
            broker.task_done()
        except:
            if time.time() - ultima_alerta_time > 8:
                socketio.emit('reset_semaforo', {'semaforo': 'verde'})
            continue

@app.route('/')
def index():
    return """
    <!DOCTYPE html>
    <html lang="es">
    <head>
        <meta charset="UTF-8">
        <title>SOC Real-Time Mission Control</title>
        <script src="https://cdnjs.cloudflare.com/ajax/libs/socket.io/4.0.1/socket.io.js"></script>
        <style>
            :root { --bg: #05070a; --card: #0d1117; --accent: #58a6ff; --crit: #f85149; --warn: #d29922; --ok: #3fb950; }
            body { font-family: 'Courier New', monospace; background: var(--bg); color: #c9d1d9; margin: 0; padding: 20px; overflow-x: hidden; }
            
            .dashboard-grid { display: grid; grid-template-columns: 1fr 3fr; gap: 20px; }
            
            /* SEMÁFORO TÉCNICO */
            .traffic-light {
                background: #161b22; padding: 20px; border-radius: 15px; border: 1px solid #30363d;
                display: flex; flex-direction: column; align-items: center; gap: 15px;
            }
            .light { width: 60px; height: 60px; border-radius: 50%; background: #21262d; border: 3px solid #30363d; transition: 0.3s; }
            .active-rojo { background: var(--crit); box-shadow: 0 0 30px var(--crit); border-color: #ff7b72; }
            .active-amarillo { background: var(--warn); box-shadow: 0 0 30px var(--warn); border-color: #e3b341; }
            .active-verde { background: var(--ok); box-shadow: 0 0 30px var(--ok); border-color: #56d364; }

            /* CARDS */
            .card { background: var(--card); border: 1px solid #30363d; padding: 15px; border-radius: 10px; margin-bottom: 15px; }
            .stat-val { font-size: 2em; font-weight: bold; color: var(--accent); }
            
            /* TABLA DE LOGS */
            table { width: 100%; border-collapse: collapse; font-size: 0.9em; }
            th { text-align: left; border-bottom: 1px solid #30363d; padding: 10px; color: var(--accent); }
            td { padding: 8px; border-bottom: 1px solid #21262d; }
            .crit-row { background: rgba(248, 81, 73, 0.1); color: var(--crit); animation: blink 1s infinite; }
            @keyframes blink { 50% { opacity: 0.7; } }

            .latency-monitor { color: var(--ok); font-size: 0.8em; margin-top: 10px; }
        </style>
    </head>
    <body>
        <h1 style="color: var(--accent); border-bottom: 1px solid #30363d; padding-bottom: 10px;">🛡️ SOC MISSION CONTROL <span style="float:right; font-size:0.5em;">SYSTEM v4.0</span></h1>
        
        <div class="dashboard-grid">
            <aside>
                <div class="traffic-light">
                    <div id="l-rojo" class="light"></div>
                    <div id="l-amarillo" class="light"></div>
                    <div id="l-verde" class="light"></div>
                    <p id="status-text">ANALIZANDO...</p>
                </div>
                <div class="card" style="margin-top:20px;">
                    <div>TOTAL EVENTOS</div>
                    <div id="total" class="stat-val">0</div>
                    <div class="latency-monitor">LATENCIA: <span id="lat-prom">0</span>ms</div>
                </div>
            </aside>

            <main>
                <div class="card" style="display: flex; justify-content: space-around; text-align: center;">
                    <div>BUFFER<br><span id="buf" class="stat-val">0</span></div>
                    <div>AMENAZAS<br><span id="crit" class="stat-val" style="color:var(--crit)">0</span></div>
                    <div>INFO<br><span id="info" class="stat-val" style="color:var(--ok)">0</span></div>
                </div>

                <div class="card">
                    <table>
                        <thead><tr><th>TIMESTAMP</th><th>ORIGEN</th><th>TIPO</th><th>LATENCIA</th></tr></thead>
                        <tbody id="log-table"></tbody>
                    </table>
                </div>
            </main>
        </div>

        <script>
            var socket = io();
            function updateUI(data) {
                document.getElementById('total').innerText = data.stats.TOTAL;
                document.getElementById('info').innerText = data.stats.INFO;
                document.getElementById('crit').innerText = data.stats.CRIT;
                document.getElementById('buf').innerText = data.buffer;
                document.getElementById('lat-prom').innerText = data.stats.LATENCIA_PROM;

                // Semáforo
                ['rojo', 'amarillo', 'verde'].forEach(c => document.getElementById('l-'+c).className = 'light');
                document.getElementById('l-'+data.semaforo).className = 'light active-'+data.semaforo;

                // Tabla
                var row = document.getElementById('log-table').insertRow(0);
                if(data.log_entry.prio == 0) row.className = "crit-row";
                row.innerHTML = `<td>${data.log_entry.time}</td><td>${data.log_entry.origen}</td><td>${data.log_entry.tipo}</td><td>${data.latencia_actual}ms</td>`;
                if(document.getElementById('log-table').rows.length > 12) document.getElementById('log-table').deleteRow(12);
            }

            socket.on('update_stats', updateUI);
            socket.on('reset_semaforo', function(d){ 
                ['rojo', 'amarillo', 'verde'].forEach(c => document.getElementById('l-'+c).className = 'light');
                document.getElementById('l-verde').className = 'light active-verde';
            });
        </script>
    </body>
    </html>
    """

if __name__ == "__main__":
    threading.Thread(target=receptor_tcp, daemon=True).start()
    threading.Thread(target=motor_procesamiento, daemon=True).start()
    socketio.run(app, port=5000)