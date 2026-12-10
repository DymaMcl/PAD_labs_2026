# PAD 2026 — Programarea Aplicațiilor Distribuite

Autor: **Dumitru Micleușanu**

| Laborator | Branch | Pe scurt |
|---|---|---|
| [Laboratorul 1](laborator_1) | [`laborator_1`](https://github.com/DymaMcl/PAD_labs_2026/tree/laborator_1) | Comunicare fiabilă și mesagerie: producer → broker → consumer, ACK/NACK, retry, deduplicare, ordonare, DLQ |
| [Laboratorul 2](laborator_2) | [`laborator_2`](https://github.com/DymaMcl/PAD_labs_2026/tree/laborator_2) | RPC, contracte și integrare: serviciu gRPC de conturi (v1/v2), deadline, idempotență, fallback |
| [Laboratorul 3](laborator_3) | [`laborator_3`](https://github.com/DymaMcl/PAD_labs_2026/tree/laborator_3) | Cache și reziliență la încărcare: reverse proxy, round-robin, cache, timeout, retry, circuit breaker |

Fiecare laborator are branch-ul lui, construit peste cel anterior. Branch-ul `main` conține versiunea finală, cu toate cele trei laboratoare.

## Pornire — interfața web (Rust)

Toate laboratoarele se rulează și se prezintă dintr-un **panou web local**, scris în Rust: [`interfata_rust`](interfata_rust).

**Windows:** dublu-clic pe **`PORNESTE.bat`**. Browserul se deschide singur la <http://localhost:8080/>.
**Linux / macOS:** `./porneste.sh`

Ai nevoie de [Go 1.22+](https://go.dev/dl/) și [Rust](https://rustup.rs). La prima deschidere, panoul compilează singur programele laboratorului. Apoi alegi sus *Laboratorul 1 / 2 / 3* și apeși **▶ Rulează automat** la scenariul dorit.
