# PAD 2026 — Programarea Aplicațiilor Distribuite

Autor: **Dumitru Micleușanu**

Acest branch (`laborator_2`) conține:

| Laborator | Pe scurt |
|---|---|
| [Laboratorul 1](laborator_1) | Comunicare fiabilă și mesagerie: producer → broker → consumer, ACK/NACK, retry, deduplicare, ordonare, DLQ |
| [Laboratorul 2](laborator_2) | RPC, contracte și integrare: serviciu gRPC de conturi (v1/v2), deadline, idempotență, fallback |

Celelalte laboratoare sunt pe branch-urile lor; branch-ul `main` conține versiunea finală, cu toate laboratoarele.

## Pornire — interfața web (Rust)

**Windows:** dublu-clic pe **`PORNESTE.bat`**. Browserul se deschide singur la <http://localhost:8080/>.
**Linux / macOS:** `./porneste.sh`

Ai nevoie de [Go 1.22+](https://go.dev/dl/) și [Rust](https://rustup.rs). La prima deschidere, panoul compilează singur programele laboratorului; apoi apeși **▶ Rulează automat** la scenariul dorit. Detalii: [`interfata_rust`](interfata_rust).
