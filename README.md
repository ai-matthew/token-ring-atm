# Token Ring ATM

Sistema di transazioni bancarie distribuite con mutua esclusione a **Token Ring**.
Progetto finale (Progetto 1) per l'esame di *Intelligenza artificiale distribuita*, Laurea Magistrale LM-32, Università Telematica San Raffaele Roma.

**Studente:** Mattia Poso, matricola 0322600123

## Cosa fa

Quattro ATM, ciascuno un processo separato in un proprio terminale, operano su un unico conto bancario condiviso con saldo iniziale 1000.
I nodi formano un anello logico su localhost:

```
ATM1 -> ATM2 -> ATM3 -> ATM4 -> ATM1
```

Nel sistema circola un solo token. Solo il nodo che lo possiede può entrare in sezione critica ed eseguire un deposito o un prelievo.
Non esiste memoria condivisa: il saldo viaggia **dentro** il token, quindi chi ha il token ha anche l'unica copia valida del saldo.
Ogni nodo conosce soltanto la porta del proprio successore, e tutto il coordinamento avviene tramite messaggi TCP in formato JSON.

## Requisiti

- Python 3.8 o superiore (sviluppato e testato con Python 3.13.0 su Windows)
- Nessuna libreria esterna: solo libreria standard (`socket`, `threading`, `queue`, `json`, `argparse`, `sys`, `time`, `datetime`)
- Nessuna compilazione e nessun file di configurazione

## Avvio

Aprire **quattro terminali** nella cartella che contiene `atm.py` (su Windows: tasto destro nella cartella, *Apri nel terminale*) e lanciare un nodo per terminale.
Per riprodurre l'esempio della traccia:

```
Terminale 2:  py atm.py 2 --tx prelievo:200
Terminale 3:  py atm.py 3 --tx deposito:100
Terminale 4:  py atm.py 4 --tx prelievo:500
Terminale 1:  py atm.py 1
```

ATM1 va avviato per ultimo perché crea l'unico token del sistema. Su Linux o macOS si usa `python3` al posto di `py`.

| Nodo | Porta           | Successore |
|------|-----------------|------------|
| ATM1 | 127.0.0.1:5001  | ATM2       |
| ATM2 | 127.0.0.1:5002  | ATM3       |
| ATM3 | 127.0.0.1:5003  | ATM4       |
| ATM4 | 127.0.0.1:5004  | ATM1       |

**Parametri**

- `id`: numero del nodo, da 1 a 4 (obbligatorio)
- `--tx`: transazioni precaricate, nel formato `operazione:importo` (facoltativo)
- `--hold`: secondi per cui ogni nodo trattiene il token, default 1.5 (facoltativo)

**Comandi da digitare mentre il nodo gira**

- `deposito 100` oppure `prelievo 50`: accoda una transazione, che viene eseguita al prossimo arrivo del token
- `coda`: mostra quante transazioni sono in attesa
- `esci` oppure Ctrl+C: arresta il nodo

## Log

Ogni riga riporta l'orario e il nome del nodo, così in ogni terminale si riconosce subito quale ATM è in esecuzione:

```
[ATM2] TOKEN RICEVUTO       hop 2, saldo 1000
[ATM2] >>> INIZIO TX        prelievo 200
[ATM2] <<< FINE TX          prelievo 200 OK
[ATM2] SALDO AGGIORNATO     1000 -> 800
[ATM2] TOKEN INOLTRATO      -> ATM3 (hop 2, saldo 800)
```

I log vengono salvati anche nei file `atm1.log`, `atm2.log`, `atm3.log` e `atm4.log`.
Un prelievo superiore al saldo viene registrato come `RIFIUTATA (fondi insufficienti)` e non modifica il saldo.

## Contenuto del repository

- `atm.py`: codice sorgente completo, commentato nelle parti di gestione del token, scambio di messaggi e sezione critica
- Video dimostrativo: registrazione dello schermo, senza tagli, con i quattro nodi in esecuzione su terminali separati, la circolazione del token e l'esecuzione delle transazioni
- `README.md`: questo file
