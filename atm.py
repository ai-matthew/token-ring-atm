"""
atm.py - Nodo ATM di un sistema bancario distribuito con mutua esclusione Token Ring.

Ogni ATM e' un processo separato, eseguito nel proprio terminale, che:
  - ascolta su una porta di localhost (5001..5004);
  - conosce SOLO la porta del proprio successore nell'anello logico
    ATM1 -> ATM2 -> ATM3 -> ATM4 -> ATM1;
  - comunica esclusivamente tramite scambio di messaggi TCP (JSON);
  - entra in sezione critica (transazione sul saldo) SOLO quando possiede il token.

Non esiste memoria condivisa: il saldo del conto viaggia DENTRO il messaggio TOKEN.
Chi possiede il token e' l'unico a conoscere (e poter modificare) il saldo corrente.

Uso:
    py atm.py <id> [--tx prelievo:200 deposito:100 ...] [--hold 1.5]

Esempi (esempio della traccia, un terminale per nodo):
    py atm.py 1
    py atm.py 2 --tx prelievo:200
    py atm.py 3 --tx deposito:100
    py atm.py 4 --tx prelievo:500

Durante l'esecuzione si possono digitare nel terminale comandi come:
    deposito 100      prelievo 50      coda      esci
"""

import argparse
import json
import queue
import socket
import sys
import threading
import time
from datetime import datetime

HOST = "127.0.0.1"          # tutti i nodi girano su localhost
BASE_PORT = 5000            # ATMn ascolta su BASE_PORT + n
NUM_NODES = 4               # la traccia richiede esattamente 4 nodi
INITIAL_BALANCE = 1000      # saldo iniziale del conto condiviso


# ---------------------------------------------------------------------------
# Logging: ogni riga e' prefissata da orario e nome del nodo, cosi' nel video
# e nei file di log si riconosce sempre quale nodo sta parlando.
# ---------------------------------------------------------------------------
class Logger:
    def __init__(self, node_id):
        self.name = f"ATM{node_id}"
        self.file = open(f"atm{node_id}.log", "a", encoding="utf-8")
        self.lock = threading.Lock()   # evita righe mescolate tra i due thread

    def log(self, tag, msg=""):
        ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        line = f"{ts} [{self.name}] {tag:<20} {msg}".rstrip()
        with self.lock:
            print(line, flush=True)
            self.file.write(line + "\n")
            self.file.flush()


class ATMNode:
    def __init__(self, node_id, preloaded_tx, hold_time):
        self.id = node_id
        self.port = BASE_PORT + node_id
        # Unica conoscenza della topologia: il successore nell'anello.
        succ_id = node_id % NUM_NODES + 1
        self.succ_name = f"ATM{succ_id}"
        self.succ_port = BASE_PORT + succ_id

        self.hold_time = hold_time          # secondi di "possesso" del token (per rendere visibile la circolazione)
        self.pending = queue.Queue()        # coda LOCALE delle transazioni richieste a questo ATM
        for tx in preloaded_tx:
            self.pending.put(tx)

        self.in_critical_section = False    # usato solo per i log/asserzioni
        self.running = True
        self.logger = Logger(node_id)

    # -----------------------------------------------------------------------
    # SCAMBIO DI MESSAGGI
    # -----------------------------------------------------------------------
    def send_token(self, token):
        """Inoltra il token al successore. Se il successore non e' ancora
        avviato (connessione rifiutata), riprova ogni secondo: il token NON
        viene mai duplicato ne' perso, resta in mano a questo nodo finche'
        l'invio non riesce."""
        payload = (json.dumps(token) + "\n").encode("utf-8")
        attempts = 0
        while self.running:
            try:
                with socket.create_connection((HOST, self.succ_port), timeout=5) as s:
                    s.sendall(payload)
                self.logger.log("TOKEN INOLTRATO", f"-> {self.succ_name} (hop {token['hop']}, saldo {token['balance']})")
                return
            except OSError:
                attempts += 1
                if attempts == 1:
                    self.logger.log("ATTESA SUCCESSORE", f"{self.succ_name} non raggiungibile, riprovo...")
                time.sleep(1)

    def listen(self):
        """Thread di ascolto: accetta connessioni dal predecessore e riceve
        i messaggi. L'unico tipo di messaggio previsto e' TOKEN."""
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((HOST, self.port))
        server.listen()
        server.settimeout(1.0)   # per poter controllare self.running
        self.logger.log("AVVIO", f"in ascolto su {HOST}:{self.port}, successore {self.succ_name} ({self.succ_port})")

        while self.running:
            try:
                conn, _ = server.accept()
            except socket.timeout:
                continue
            with conn:
                data = b""
                while not data.endswith(b"\n"):
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    data += chunk
            if not data:
                continue
            msg = json.loads(data.decode("utf-8"))
            if msg.get("type") == "TOKEN":
                self.on_token(msg)
        server.close()

    # -----------------------------------------------------------------------
    # GESTIONE DEL TOKEN
    # -----------------------------------------------------------------------
    def on_token(self, token):
        """Chiamato quando arriva il token: e' l'UNICO punto da cui si entra
        in sezione critica. Poiche' nel sistema esiste un solo token, al
        massimo un nodo alla volta puo' trovarsi qui dentro."""
        token["hop"] += 1
        self.logger.log("TOKEN RICEVUTO", f"hop {token['hop']}, saldo {token['balance']}")

        # Il token viene trattenuto un poco per rendere visibile la circolazione.
        time.sleep(self.hold_time / 2)

        if self.pending.empty():
            self.logger.log("NESSUNA RICHIESTA", "inoltro immediato")
        else:
            tx = self.pending.get()
            self.critical_section(token, tx)

        time.sleep(self.hold_time / 2)
        self.send_token(token)

    # -----------------------------------------------------------------------
    # SEZIONE CRITICA: transazione atomica sul saldo
    # -----------------------------------------------------------------------
    def critical_section(self, token, tx):
        """Esegue UNA transazione. Il token non viene inoltrato finche' questa
        funzione non termina, quindi la transazione e' atomica: nessun altro
        nodo puo' leggere o scrivere il saldo nel frattempo."""
        op, amount = tx
        self.in_critical_section = True
        self.logger.log(">>> INIZIO TX", f"{op} {amount}")

        balance = token["balance"]                         # 1. lettura del saldo corrente
        if op == "prelievo" and amount > balance:          # 2. validazione
            esito = "RIFIUTATA (fondi insufficienti)"
            new_balance = balance
        else:
            new_balance = balance + amount if op == "deposito" else balance - amount   # 3. aggiornamento
            esito = "OK"
        token["balance"] = new_balance                     # 4. scrittura del nuovo valore (nel token)
        token["last_tx"] = f"ATM{self.id} {op} {amount} {esito}"
        self.logger.log("<<< FINE TX", f"{op} {amount} {esito}")              # 5. registrazione (log)
        self.logger.log("SALDO AGGIORNATO", f"{balance} -> {new_balance}")
        self.in_critical_section = False

    # -----------------------------------------------------------------------
    # INPUT DA TASTIERA: aggiunge richieste alla coda, NON tocca il saldo
    # -----------------------------------------------------------------------
    def keyboard(self):
        for line in sys.stdin:
            parts = line.strip().lower().split()
            if not parts:
                continue
            if parts[0] in ("esci", "exit", "quit"):
                self.running = False
                break
            if parts[0] == "coda":
                self.logger.log("CODA", f"{self.pending.qsize()} transazioni in attesa")
                continue
            if len(parts) == 2 and parts[0] in ("deposito", "prelievo") and parts[1].isdigit() and int(parts[1]) > 0:
                self.pending.put((parts[0], int(parts[1])))
                self.logger.log("RICHIESTA IN CODA", f"{parts[0]} {parts[1]} (attendo il token)")
            else:
                print("Comandi: deposito <importo> | prelievo <importo> | coda | esci", flush=True)

    def start(self):
        threading.Thread(target=self.listen, daemon=True).start()
        threading.Thread(target=self.keyboard, daemon=True).start()
        time.sleep(0.5)  # lascia partire il server prima di generare il token

        # ATM1 crea l'UNICO token del sistema (stato iniziale della traccia).
        if self.id == 1:
            token = {"type": "TOKEN", "balance": INITIAL_BALANCE, "hop": 0, "last_tx": None}
            self.logger.log("TOKEN CREATO", f"saldo iniziale {INITIAL_BALANCE}")
            threading.Thread(target=self.on_token, args=(token,), daemon=True).start()

        try:
            while self.running:
                time.sleep(0.2)
        except KeyboardInterrupt:
            pass
        self.logger.log("ARRESTO")


def parse_tx(items):
    out = []
    for it in items:
        op, amount = it.split(":")
        op = op.lower()
        if op not in ("deposito", "prelievo"):
            raise ValueError(f"operazione sconosciuta: {op}")
        out.append((op, int(amount)))
    return out


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Nodo ATM - Token Ring")
    p.add_argument("id", type=int, choices=range(1, NUM_NODES + 1), help="identificativo del nodo (1-4)")
    p.add_argument("--tx", nargs="*", default=[], help="transazioni precaricate, es. prelievo:200 deposito:100")
    p.add_argument("--hold", type=float, default=1.5, help="secondi di possesso del token (default 1.5)")
    a = p.parse_args()
    ATMNode(a.id, parse_tx(a.tx), a.hold).start()
