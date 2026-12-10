# Laborator 3 — Cache și tratarea rezilientă a încărcării

**Student:** Dumitru Micleușanu

**Disciplina:** Programarea Aplicațiilor Distribuite (PAD), 2026

Continuarea [laboratorului 2](../laborator_2). Obiectivul este să măsurăm cum se comportă citirile de sold când una dintre replici încetinește sau se oprește în timp ce sosesc cereri. Proxy-ul HTTP distribuie apelurile între trei procese care folosesc același cod `accounts.Store` din laboratorul 2.

| Concept | Unde este implementat |
|---|---|
| Reverse proxy și round-robin | `proxy/proxy.go` — `GET /accounts/{id}`, rotație între replici și probe HTTP active |
| Cache cu TTL și invalidare | `proxy/cache.go` — LRU limitat, `DELETE /admin/cache`, expirare și răspuns stale la eșec |
| Timeout, retry și jitter | `proxy/proxy.go` — deadline pe încercare și buget total, backoff exponențial cu jitter |
| Circuit breaker | `proxy/breaker.go` — stare independentă pe replică, o singură cerere de probă în half-open |
| Bulkhead | `proxy/proxy.go` — limită de cereri în curs, fallback stale sau HTTP 429 |
| Defecte și măsurători | `backend/main.go`, `cmd/demo/`, [rezultate brute](results/measurements.json) |

## 1. Arhitectură

```mermaid
flowchart LR
    C[Client HTTP] --> P[Proxy :8090]
    P --> K[(Cache local LRU)]
    P --> B1[Conturi :8091]
    P --> B2[Conturi :8092]
    P --> B3[Conturi :8093]
    B1 --> S[Cod accounts.Store din lab. 2]
    B2 --> S
    B3 --> S
```

### Structura proiectului

```text
laborator_3/
├── backend/       adaptorul HTTP pentru accounts.Store și injectarea defectelor
├── proxy/         distribuție, cache, timeout, retry, breaker și bulkhead
├── cmd/proxy/     executabilul HTTP
├── cmd/demo/      pornire locală și benchmark cu procese reale
└── results/       măsurători brute și rezumatul fiecărui scenariu
```

Fiecare proces pornește cu același sold demonstrativ de 1000 de unități minore în `ACC-1`. Citirea unui cont absent urmează contractul de citire al magazinului din laboratorul 2 și întoarce soldul zero. Replicile au stocuri independente, populate identic pentru acest flux de citire. Un jurnal existent se poate încărca prin `ACCOUNTS_JOURNAL` la lansarea unei replici individuale.

## 2. Cache și contract HTTP

- `GET /accounts/ACC-1` întoarce `account_id`, `balance_minor` și `version`. `HEAD` folosește aceeași reprezentare. Cheia de cache este ID-ul contului. Proxy-ul admite doar ID-uri de forma `ACC-<1–9 cifre>` și cereri fără parametri.
- Proxy-ul păstrează în memorie numai răspunsurile HTTP 200 cu JSON valid. TTL-ul începe la finalizarea citirii. După TTL, proxy-ul încearcă revalidarea sincronă. La eșec sau saturație poate servi copia din fereastra `CACHE_STALE`. Antetele `X-Cache: HIT|MISS|STALE` și `Age` (pentru STALE) arată proveniența și vechimea răspunsului.
- `DELETE /admin/cache` invalidează toate intrările. O citire începută anterior poate răspunde clientului, iar generația cache-ului îi împiedică rezultatul să repopuleze cache-ul după invalidare. Intrările expirate sunt retrase la acces, iar LRU limitează memoria și pentru cheile accesate o singură dată.
- `GET /stats` arată rezultatele din cache, reîncercările, saturația, eșecurile upstream și starea fiecărei replici. Jurnalele includ HIT/MISS/STALE, retry, schimbări de sănătate, tranziții de circuit și respingeri.

## 3. Tratarea defectelor

1. **Distribuție.** Fiecare citire necesară pornește de la următoarea replică în rotație. Proxy-ul ocolește replicile cu probe de sănătate eșuate sau cu circuit indisponibil. O replică lentă la citire poate răspunde în continuare la `/health`. Circuitul evaluează eșecurile din calea reală a citirii.
2. **Deadline.** Transportul limitează conectarea. Fiecare încercare are un deadline care include răspunsul complet, inclusiv corpul. Deadline-ul total acoperă toate încercările și pauzele dintre ele. Contextul anulat oprește inclusiv latența artificială în backend.
3. **Retry.** Upstream-ul primește doar citiri GET idempotente. La eroare de transport, timeout sau 5xx, proxy-ul încearcă următoarea replică eligibilă. Pauza maximă crește exponențial până la plafon, iar pauza efectivă este aleasă aleator între jumătatea plafonului curent și plafon. Când nu există o replică eligibilă, selectarea se termină imediat cu HTTP 503.
4. **Circuit.** În starea closed, succesele resetează contorul de eșecuri consecutive. La prag, circuitul trece în open. După perioada de așteptare permite o singură citire în half-open. Succesul închide circuitul, iar eșecul îl redeschide.
5. **Bulkhead.** Cache HIT răspunde înainte de a ocupa un slot. Cererile rămase ocupă cel mult `MAX_IN_FLIGHT` sloturi, inclusiv pauzele de retry. Dacă toate sunt ocupate, proxy-ul servește STALE dacă intrarea este încă eligibilă sau întoarce HTTP 429 imediat.

## 4. Configurație

Variabilele de mediu urmează formatul Go pentru durate (de exemplu, `150ms`, `1s`).

| Variabilă | Implicit | Efect |
|---|---:|---|
| `PROXY_ADDR` | `127.0.0.1:8090` | Adresa proxy-ului |
| `BACKENDS` | `http://127.0.0.1:8091,http://127.0.0.1:8092,http://127.0.0.1:8093` | Originile pentru rotație, separate prin virgulă |
| `CACHE_TTL` | `1s` | Intervalul HIT, cu `0s` pentru dezactivare |
| `CACHE_STALE` | `30s` | Fereastra suplimentară pentru fallback, cu `0s` pentru dezactivare |
| `CACHE_SIZE` | `2048` | Numărul maxim de intrări LRU |
| `CONNECT_TIMEOUT` | `100ms` | Conectare și handshake TLS |
| `READ_TIMEOUT` | `150ms` | Bugetul complet al unei încercări, inclusiv citirea corpului |
| `TOTAL_TIMEOUT` | `450ms` | Bugetul total upstream |
| `RETRIES` | `2` | Număr maxim de reîncercări după prima încercare |
| `RETRY_BACKOFF`, `RETRY_BACKOFF_MAX` | `20ms`, `80ms` | Pauza inițială și plafonul înainte de jitter |
| `BREAKER_FAILURES`, `BREAKER_WAIT` | `3`, `1s` | Pragul de eșecuri consecutive și timpul în open |
| `MAX_IN_FLIGHT` | `16` | Cereri simultane permise către upstream |
| `HEALTH_INTERVAL`, `HEALTH_TIMEOUT` | `250ms`, `100ms` | Frecvența și bugetul probelor |
| `BYPASS_PROTECTION` | `false` | Mod experimental care păstrează rotația, cache-ul configurat și deadline-ul total, cu celelalte politici oprite |
| `BACKEND_ADDR` | `127.0.0.1:8091` | Adresa unei replici pornite separat |
| `BACKEND_LATENCY_MS` | `0` | Întârzierea inițială pe citire |
| `BACKEND_ERROR_RATE` | `0` | Probabilitatea unui 500 injectat pe citire, între 0 și 1 |
| `BACKEND_DOWN` | `false` | Cu `true`, replica răspunde 503 la citire și la probe |
| `ACCOUNTS_JOURNAL` | gol | Jurnal din laboratorul 2 pentru o replică lansată separat |

`cmd/demo` alege adresele pe loopback pornind de la `-port`; în modul benchmark fixează configurația experimentală pentru fiecare scenariu.

## 5. Rulare

**Cel mai simplu:** dublu-clic pe `PORNESTE.bat` din folderul principal al repository-ului. Se deschide panoul web comun (scris în Rust); acolo alegi tab-ul **Laboratorul 3**. Din panou pornești replicile și proxy-ul, injectezi defecte, rulezi scenariul critic (fără protecții vs. cu protecții) și benchmark-ul, fără comenzi în terminal.

Manual, din terminal:

Cu Go 1.22 sau ulterior, din acest director:

```sh
go run ./cmd/demo
```

Comanda construiește executabilele, pornește proxy-ul și cele trei replici pe porturile 8090–8093 și le oprește la Ctrl+C. Adaptorul se construiește în contextul modulului `laborator_2`, cu dependențele sale deja incluse în `vendor/`. Pentru a construi numai adaptorul, din `laborator_2`:

```sh
go build -o ../laborator_3/backend.exe ../laborator_3/backend/main.go
```

### Panou web

Deschide [panoul local](http://127.0.0.1:8090/) după pornire. Panoul afișează sănătatea și circuitul fiecărei replici, contoarele proxy-ului și rezultatul citirii unui cont cu antetul `X-Cache`. Poți invalida cache-ul, aplica sau elimina defecte pe o replică și lansa un test scurt în paralel cu p50, p95, p99 și distribuția răspunsurilor. Panoul este inclus în executabilul proxy-ului. Testul din browser folosește un număr fix de clienți simultani, iar benchmark-ul din secțiunea 6 programează cererile la o rată fixă.

În PowerShell, cu sistemul pornit:

```powershell
Invoke-RestMethod http://127.0.0.1:8090/accounts/ACC-1
Invoke-RestMethod http://127.0.0.1:8090/stats
Invoke-RestMethod http://127.0.0.1:8091/admin/faults -Method Put -ContentType application/json -Body '{"latency_ms":2000,"error_rate":0.2,"down":false}'
Invoke-RestMethod http://127.0.0.1:8091/admin/faults -Method Put -ContentType application/json -Body '{"down":true}'
Invoke-RestMethod http://127.0.0.1:8091/admin/faults -Method Put -ContentType application/json -Body '{}'
Invoke-RestMethod http://127.0.0.1:8090/admin/cache -Method Delete
```

`PUT /admin/faults` înlocuiește configurația defectelor pe replica respectivă. Omiterea unui câmp îl resetează la valoarea zero. Porturile locale permit demonstrarea și inspectarea defectelor chiar când ruta de citire a replicii este indisponibilă.

## 6. Scenariul critic și măsurători

```sh
go test ./...
go run ./cmd/demo -bench -rate 400 -duration 4s -out results/measurements.json
```

Benchmark-ul lansează câte o topologie nouă pe scenariu. Datele sunt locale și replica sănătoasă are o latență artificială de 5 ms. Scriptul preîncarcă 12 chei, trimite trafic continuu pe alte chei timp de o secundă, apoi injectează defectul în prima replică și începe fereastra măsurată. Scenariul lent setează latența acelei replici la 2 s, iar scenariul de indisponibilitate îi termină procesul. Fereastra măsurată are 1.600 de cereri programate la 400/s independent de răspunsuri. 75% citesc cele 12 conturi frecvente, iar 25% folosesc chei unice.

p50, p95 și p99 sunt percentile nearest-rank ale duratei de la momentul programat până la citirea completă a răspunsului. Includ erori și întârzieri de lansare ale generatorului. Debitul împarte cererile finalizate la timpul până la ultimul răspuns, inclusiv golirea cererilor în curs. Erorile cuprind toate răspunsurile din afara clasei 2xx și erorile de transport. JSON-ul are mostrele individuale, starea proxy-ului înainte și după defect, precum și distribuția codurilor HTTP și a rezultatelor din cache.

### Rezultatul măsurat

Rulare locală pe Windows amd64, cu Go 1.22.12. Valorile provin din [fișierul JSON](results/measurements.json).

| Scenariu | p50 (ms) | p95 (ms) | p99 (ms) | Cereri/s | Erori | HIT | STALE |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1. Sănătos, fără cache | 23,10 | 31,17 | 42,04 | 394,58 | 0,00% | 0 | 0 |
| 2. Sănătos, cu cache | 11,48 | 43,01 | 90,89 | 398,56 | 0,00% | 1148 | 0 |
| 3. O replică la 2 s, fără protecții | 28,13 | 2029,09 | 2080,55 | 261,98 | 0,00% | 0 | 0 |
| 4. O replică la 2 s, cu protecții | 10,33 | 28,44 | 37,42 | 398,22 | 0,81% | 1142 | 4 |
| 5. O replică oprită, cu protecții | 10,49 | 28,17 | 31,25 | 398,25 | 0,06% | 1149 | 2 |

Cache-ul sănătos a servit 71,75% dintre cereri direct și a redus p50 de la 23,10 ms la 11,48 ms. Mediana cererilor HIT a fost 8,11 ms. p95 și p99 au crescut în această rulare. Cererile pe chei noi au mers în continuare la backend, iar p99 al întârzierii de lansare a generatorului a fost 25,21 ms în scenariul cu cache și 15,51 ms în referință. Pentru estimarea precisă a efectului asupra cozii de latență sunt necesare rulări repetate.

În scenariul lent, protecțiile au redus p99 de circa 56 de ori și au ridicat debitul de la 261,98 la 398,22 cereri/s. Cele 13 răspunsuri HTTP 429 au limitat volumul de lucru admis, iar alte patru cereri au primit STALE. Proxy-ul a efectuat 11 reîncercări și a terminat cu circuitul deschis pentru replica lentă, deși sonda HTTP a rămas sănătoasă. În scenariul cu procesul oprit, sonda a marcat replica indisponibilă, iar restul topologiei a servit 1599 de răspunsuri 200 și un singur 429.

## 7. Limite și concluzii

Cache-ul local poate servi date vechi în intervalul configurat, dacă privilegiem continuitatea citirilor. O invalidare este necesară după actualizări ale datelor pe care vrem să le facem vizibile imediat. Replicile demonstrative nu implementează replicarea jurnalului sau coordonarea scrierilor. Endpointurile de administrare sunt destinate rulării locale de laborator.

O cerere eligibilă pentru retry poate produce până la trei apeluri upstream. Jitter-ul distribuie aceste apeluri în timp și reduce vârfurile sincronizate după un incident. Limita de concurență și bugetul de timp restrâng amplificarea, iar breakerul reduce traficul repetat către replica identificată ca lentă. Cache-ul protejează în special cheile accesate repetat. Cererile pentru chei noi pot primi 429 în timpul detectării degradării, când sloturile sunt ocupate.
