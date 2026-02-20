import time
import random
import json
import socket

def iniciar_agente():
    HOST = '127.0.0.1'
    PORT = 5555
    print("🚀 AGENTE ACTIVADO - MODO ALTA FRECUENCIA")

    while True:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.connect((HOST, PORT))
                while True:
                    prio = random.choices([0, 3], weights=[8, 92])[0]
                    log = {
                        "timestamp": time.time(), # CRUCIAL PARA TIEMPO REAL
                        "priority": prio,
                        "source": random.choice(["AWS-WAF-01", "DB-CORE", "NGINX-PROD"])
                    }
                    s.sendall((json.dumps(log) + "\n").encode('utf-8'))
                    time.sleep(0.06) 
        except:
            time.sleep(2)

if __name__ == "__main__":
    iniciar_agente()