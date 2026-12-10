//! Construirea comenzilor pentru procesele Go ale laboratoarelor.
//!
//! Panoul NU executa comenzi arbitrare primite din browser: fiecare tip de
//! proces are o lista fixa de parametri, iar valorile sunt validate (numere in
//! intervale, nume doar cu litere/cifre). Asa interfata ramane sigura chiar
//! daca cineva trimite cereri manuale catre ea.

use crate::http::Query;
use std::path::{Path, PathBuf};

/// Porturile laboratorului 3: proxy-ul si cele trei replici.
pub const LAB3_PROXY_PORT: u16 = 8090;
pub const LAB3_REPLICA_PORTS: [u16; 3] = [8091, 8092, 8093];
/// Benchmark-ul porneste propria topologie, pe alte porturi decat sistemul live.
pub const LAB3_BENCH_PORT: u16 = 8190;

/// Un laborator detectat in repository.
#[derive(Debug, Clone)]
pub struct Lab {
    pub id: String, // "lab1" | "lab2" | "lab3"
    pub title: String,
    pub dir: PathBuf,
}

impl Lab {
    pub fn is_lab2(&self) -> bool {
        self.id == "lab2"
    }

    pub fn is_lab3(&self) -> bool {
        self.id == "lab3"
    }

    /// Calea unui executabil compilat (`bin/broker` sau `bin\broker.exe`).
    pub fn bin(&self, name: &str) -> PathBuf {
        self.dir
            .join("bin")
            .join(format!("{name}{}", std::env::consts::EXE_SUFFIX))
    }

    /// Executabilele necesare laboratorului.
    pub fn binaries(&self) -> Vec<&'static str> {
        match self.id.as_str() {
            "lab3" => vec!["proxy", "backend", "demo"],
            "lab2" => vec!["broker", "producer", "consumer", "demo", "accounts"],
            _ => vec!["broker", "producer", "consumer", "demo"],
        }
    }

    /// Toate executabilele sunt compilate?
    pub fn built(&self) -> bool {
        self.binaries().iter().all(|n| self.bin(n).exists())
    }

    /// Folderul laboratorului 2 (replicile din lab. 3 se compileaza in contextul lui).
    pub fn sibling(&self, folder: &str) -> PathBuf {
        self.dir
            .parent()
            .map(|p| p.join(folder))
            .unwrap_or_default()
    }
}

/// Detecteaza laboratoarele din radacina repository-ului.
pub fn detect_labs(root: &Path) -> Vec<Lab> {
    let mut out = Vec::new();
    for (id, folder, title) in [
        (
            "lab1",
            "laborator_1",
            "Laboratorul 1 · Comunicare fiabilă și mesagerie",
        ),
        (
            "lab2",
            "laborator_2",
            "Laboratorul 2 · RPC, contracte și integrare",
        ),
        (
            "lab3",
            "laborator_3",
            "Laboratorul 3 · Cache și tratarea rezilientă a încărcării",
        ),
    ] {
        let dir = root.join(folder);
        if dir.join("go.mod").exists() {
            out.push(Lab {
                id: id.into(),
                title: title.into(),
                dir,
            });
        }
    }
    out
}

/// Tipurile de procese pe care panoul le poate porni.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Build,
    Broker,
    Accounts,
    Consumer,
    Producer,
    Demo,
    Replica,
    Proxy,
    Bench,
}

impl Kind {
    pub fn parse(s: &str) -> Option<Kind> {
        Some(match s {
            "build" => Kind::Build,
            "broker" => Kind::Broker,
            "accounts" => Kind::Accounts,
            "consumer" => Kind::Consumer,
            "producer" => Kind::Producer,
            "demo" => Kind::Demo,
            "replica" => Kind::Replica,
            "proxy" => Kind::Proxy,
            "bench" => Kind::Bench,
            _ => return None,
        })
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Kind::Build => "build",
            Kind::Broker => "broker",
            Kind::Accounts => "accounts",
            Kind::Consumer => "consumer",
            Kind::Producer => "producer",
            Kind::Demo => "demo",
            Kind::Replica => "replica",
            Kind::Proxy => "proxy",
            Kind::Bench => "bench",
        }
    }
}

/// Specificatia completa a unui proces de pornit.
#[derive(Debug, Clone)]
pub struct Spec {
    pub kind: Kind,
    pub name: String,
    pub program: PathBuf,
    pub args: Vec<String>,
    /// Variabile de mediu suplimentare (laboratorul 3 se configureaza prin ele).
    pub env: Vec<(String, String)>,
    /// Folderul de lucru; implicit folderul laboratorului.
    pub dir: Option<PathBuf>,
    /// Un singur proces cu acest (tip, nume) poate rula simultan.
    pub unique: bool,
    /// Procesul se termina singur (compilare, producer, demo, benchmark).
    pub oneshot: bool,
    /// Porturile pe care procesul trebuie sa le poata deschide.
    pub ports: Vec<u16>,
}

impl Spec {
    fn new(kind: Kind, name: &str, program: PathBuf, args: Vec<String>) -> Spec {
        Spec {
            kind,
            name: name.to_string(),
            program,
            args,
            env: Vec::new(),
            dir: None,
            unique: true,
            oneshot: false,
            ports: Vec::new(),
        }
    }

    pub fn command_line(&self) -> String {
        let prog = self
            .program
            .file_name()
            .map(|f| f.to_string_lossy().into_owned())
            .unwrap_or_default();
        let mut parts: Vec<String> = self.env.iter().map(|(k, v)| format!("{k}={v}")).collect();
        parts.push(prog);
        parts.extend(self.args.iter().cloned());
        parts.join(" ")
    }
}

fn int(q: &Query, key: &str, min: i64, max: i64, default: i64) -> Result<i64, String> {
    match q.get(key) {
        None | Some("") => Ok(default),
        Some(v) => {
            let n: i64 = v
                .trim()
                .parse()
                .map_err(|_| format!("{key}: \"{v}\" nu este un numar intreg"))?;
            if n < min || n > max {
                return Err(format!("{key} trebuie sa fie intre {min} si {max}"));
            }
            Ok(n)
        }
    }
}

fn float(q: &Query, key: &str, min: f64, max: f64, default: f64) -> Result<f64, String> {
    match q.get(key) {
        None | Some("") => Ok(default),
        Some(v) => {
            let n: f64 = v
                .trim()
                .parse()
                .map_err(|_| format!("{key}: \"{v}\" nu este un numar"))?;
            if !(min..=max).contains(&n) {
                return Err(format!("{key} trebuie sa fie intre {min} si {max}"));
            }
            Ok(n)
        }
    }
}

/// Nume permis pentru consumer/sursa: 1..24 caractere [A-Za-z0-9_-].
pub fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 24
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

const DEMO_LAB1: &[&str] = &["all", "critic", "producer", "retry", "ordering"];
const DEMO_LAB2: &[&str] = &[
    "lab2",
    "lab1",
    "toate",
    "rpc-critic",
    "ambiguitate",
    "versiuni",
    "deadline",
    "lant",
    "critic",
    "producer",
    "retry",
    "ordering",
];

/// Construieste specificatia procesului cerut, cu validarea parametrilor.
pub fn build_spec(lab: &Lab, kind: Kind, q: &Query) -> Result<Spec, String> {
    let s = |v: &str| v.to_string();
    let only_lab12 = || -> Result<(), String> {
        if lab.is_lab3() {
            Err("acest proces apartine laboratoarelor 1 si 2".into())
        } else {
            Ok(())
        }
    };
    let only_lab3 = || -> Result<(), String> {
        if lab.is_lab3() {
            Ok(())
        } else {
            Err("acest proces apartine laboratorului 3".into())
        }
    };

    let spec = match kind {
        Kind::Build => {
            let mut spec = Spec::new(
                kind,
                "compilare",
                PathBuf::from("go"),
                vec![s("build"), s("-o"), s("bin/"), s("./cmd/...")],
            );
            if lab.is_lab3() && q.get("part") == Some("backend") {
                // Replica foloseste accounts.Store din lab. 2 (cu dependintele
                // din vendor/), deci se compileaza in contextul modulului lab. 2.
                let lab2 = lab.sibling("laborator_2");
                if !lab2.join("go.mod").exists() {
                    return Err(
                        "replicile din laboratorul 3 au nevoie de folderul laborator_2".into(),
                    );
                }
                spec.name = "compilare replici".into();
                spec.args = vec![
                    s("build"),
                    s("-o"),
                    lab.bin("backend").to_string_lossy().into_owned(),
                    s("../laborator_3/backend/main.go"),
                ];
                spec.dir = Some(lab2);
            }
            spec.oneshot = true;
            spec
        }
        Kind::Broker => {
            only_lab12()?;
            let lease = int(q, "lease", 1, 120, 5)?;
            Spec::new(
                kind,
                "broker",
                lab.bin("broker"),
                vec![
                    s("-addr"),
                    s(":7070"),
                    s("-data"),
                    s("data/broker.journal"),
                    s("-lease"),
                    format!("{lease}s"),
                ],
            )
        }
        Kind::Accounts => {
            if !lab.is_lab2() {
                return Err("serviciul de conturi exista doar in laboratorul 2".into());
            }
            let mut args = vec![
                s("-grpc"),
                s(":7080"),
                s("-http"),
                s(":7081"),
                s("-data"),
                s("data/accounts.journal"),
                s("-drop-rate"),
                format!("{}", float(q, "drop_rate", 0.0, 1.0, 0.0)?),
                s("-drop-next"),
                format!("{}", int(q, "drop_next", 0, 1000, 0)?),
                s("-slow-ms"),
                format!("{}", int(q, "slow_ms", 0, 60_000, 0)?),
                s("-unavailable-next"),
                format!("{}", int(q, "unavailable_next", 0, 1000, 0)?),
            ];
            if q.flag("disable_v2") {
                args.push(s("-disable-v2"));
            }
            Spec::new(kind, "serviciu-conturi", lab.bin("accounts"), args)
        }
        Kind::Consumer => {
            only_lab12()?;
            let name = q.get("name").unwrap_or("c1").trim().to_string();
            if !valid_name(&name) {
                return Err(
                    "numele consumer-ului poate contine doar litere, cifre, - si _ (max 24)".into(),
                );
            }
            let mut args = vec![
                s("-name"),
                name.clone(),
                s("-lease"),
                format!("{}s", int(q, "lease", 1, 120, 5)?),
                s("-crash-after-effect"),
                format!("{}", int(q, "crash", 0, 1000, 0)?),
                s("-fail-rate"),
                format!("{}", float(q, "fail_rate", 0.0, 1.0, 0.0)?),
                s("-batch"),
                format!("{}", int(q, "batch", 1, 50, 1)?),
            ];
            let effect = q
                .get("effect")
                .unwrap_or(if lab.is_lab2() { "remote" } else { "local" });
            if lab.is_lab2() {
                match effect {
                    "remote" | "local" => args.extend([s("-effect"), s(effect)]),
                    _ => return Err("effect trebuie sa fie remote sau local".into()),
                }
                match q.get("api").unwrap_or("auto") {
                    "auto" | "" => {}
                    "v1" => args.extend([s("-api"), s("v1")]),
                    _ => return Err("api trebuie sa fie auto sau v1".into()),
                }
            } else if effect != "local" {
                return Err("in laboratorul 1 efectul este doar local".into());
            }
            if q.flag("naive") {
                if effect != "local" {
                    return Err(
                        "modul naiv se aplica doar efectului local (registrul din lab. 1)".into(),
                    );
                }
                args.push(s("-naive"));
            }
            Spec::new(kind, &name, lab.bin("consumer"), args)
        }
        Kind::Producer => {
            only_lab12()?;
            let mut args = vec![
                s("-count"),
                format!("{}", int(q, "count", 1, 1000, 5)?),
                s("-accounts"),
                format!("{}", int(q, "accounts", 1, 50, 1)?),
                s("-amount"),
                format!("{}", int(q, "amount", 1, 10_000_000, 100)?),
                s("-poison-every"),
                format!("{}", int(q, "poison_every", 0, 1000, 0)?),
                s("-interval"),
                s("0s"),
            ];
            if q.flag("invalid") {
                args.push(s("-invalid"));
            }
            let mut spec = Spec::new(kind, "producer", lab.bin("producer"), args);
            spec.unique = false;
            spec.oneshot = true;
            spec
        }
        Kind::Demo => {
            only_lab12()?;
            let allowed = if lab.is_lab2() { DEMO_LAB2 } else { DEMO_LAB1 };
            let default = allowed[0];
            let sc = q
                .get("scenario")
                .filter(|v| !v.is_empty())
                .unwrap_or(default);
            if !allowed.contains(&sc) {
                return Err(format!("scenariu necunoscut: {sc}"));
            }
            let mut spec = Spec::new(
                kind,
                &format!("demo {sc}"),
                lab.bin("demo"),
                vec![s("-s"), sc.to_string()],
            );
            spec.unique = false;
            spec.oneshot = true;
            spec
        }
        Kind::Replica => {
            only_lab3()?;
            let i = int(q, "index", 1, 3, 1)? as usize;
            let port = LAB3_REPLICA_PORTS[i - 1];
            let mut spec = Spec::new(kind, &format!("replica-{i}"), lab.bin("backend"), vec![]);
            spec.env = vec![
                (s("BACKEND_ADDR"), format!("127.0.0.1:{port}")),
                (
                    s("BACKEND_LATENCY_MS"),
                    format!("{}", int(q, "latency_ms", 0, 60_000, 0)?),
                ),
                (
                    s("BACKEND_ERROR_RATE"),
                    format!("{}", float(q, "error_rate", 0.0, 1.0, 0.0)?),
                ),
            ];
            if q.flag("down") {
                spec.env.push((s("BACKEND_DOWN"), s("true")));
            }
            spec
        }
        Kind::Proxy => {
            only_lab3()?;
            let backends: Vec<String> = LAB3_REPLICA_PORTS
                .iter()
                .map(|p| format!("http://127.0.0.1:{p}"))
                .collect();
            let ttl = match q.get("cache_ttl").unwrap_or("1s") {
                v @ ("0s" | "1s" | "5s" | "30s") => v.to_string(),
                "" => s("1s"),
                v => return Err(format!("cache_ttl nepermis: {v}")),
            };
            let mut spec = Spec::new(kind, "proxy", lab.bin("proxy"), vec![]);
            spec.env = vec![
                (s("PROXY_ADDR"), format!("127.0.0.1:{LAB3_PROXY_PORT}")),
                (s("BACKENDS"), backends.join(",")),
                (s("CACHE_TTL"), ttl),
            ];
            if q.flag("bypass") {
                // ca in benchmark-ul laboratorului: fara protectii, cu un
                // deadline total generos (replica lenta blocheaza cererea)
                spec.env.push((s("BYPASS_PROTECTION"), s("true")));
                spec.env.push((s("TOTAL_TIMEOUT"), s("8s")));
            }
            spec
        }
        Kind::Bench => {
            only_lab3()?;
            let rate = int(q, "rate", 50, 2000, 400)?;
            let duration = int(q, "duration", 1, 30, 4)?;
            let mut spec = Spec::new(
                kind,
                "benchmark",
                lab.bin("demo"),
                vec![
                    s("-bench"),
                    s("-port"),
                    LAB3_BENCH_PORT.to_string(),
                    s("-rate"),
                    rate.to_string(),
                    s("-duration"),
                    format!("{duration}s"),
                    s("-out"),
                    s("data/bench.json"),
                ],
            );
            spec.oneshot = true;
            spec
        }
    };
    let mut spec = spec;
    spec.ports = match kind {
        Kind::Broker => vec![7070],
        Kind::Accounts => vec![7080, 7081],
        Kind::Proxy => vec![LAB3_PROXY_PORT],
        Kind::Replica => {
            let i = int(q, "index", 1, 3, 1)? as usize;
            vec![LAB3_REPLICA_PORTS[i - 1]]
        }
        Kind::Bench => (LAB3_BENCH_PORT..LAB3_BENCH_PORT + 4).collect(),
        _ => vec![],
    };
    Ok(spec)
}

/// Este portul local ocupat de alt program? (ceva raspunde pe el sau nu il
/// putem deschide). Verificam ambele, pentru ca pe Windows un serviciu care
/// asculta pe toate interfetele nu impiedica mereu deschiderea pe 127.0.0.1.
pub fn port_busy(port: u16) -> bool {
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::time::Duration;
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    if TcpStream::connect_timeout(&addr, Duration::from_millis(150)).is_ok() {
        return true;
    }
    TcpListener::bind(addr).is_err()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lab(id: &str) -> Lab {
        Lab {
            id: id.into(),
            title: String::new(),
            dir: PathBuf::from("/tmp/repo").join(match id {
                "lab3" => "laborator_3",
                "lab2" => "laborator_2",
                _ => "laborator_1",
            }),
        }
    }

    #[test]
    fn consumer_lab1_naive_crash() {
        let q = Query::parse("name=c-naiv&crash=3&naive=1&lease=4");
        let s = build_spec(&lab("lab1"), Kind::Consumer, &q).unwrap();
        assert_eq!(s.name, "c-naiv");
        let line = s.command_line();
        assert!(line.contains("-crash-after-effect 3"), "{line}");
        assert!(line.contains("-naive"));
        assert!(line.contains("-lease 4s"));
        assert!(!line.contains(" -effect "), "lab1 nu cunoaste -effect");
    }

    #[test]
    fn consumer_lab2_remote_v1() {
        let q = Query::parse("name=c2&api=v1");
        let s = build_spec(&lab("lab2"), Kind::Consumer, &q).unwrap();
        let line = s.command_line();
        assert!(
            line.contains("-effect remote") && line.contains("-api v1"),
            "{line}"
        );
    }

    #[test]
    fn rejects_bad_values() {
        let l1 = lab("lab1");
        assert!(build_spec(&l1, Kind::Consumer, &Query::parse("name=a;rm -rf")).is_err());
        assert!(build_spec(&l1, Kind::Consumer, &Query::parse("crash=-1")).is_err());
        assert!(build_spec(&l1, Kind::Consumer, &Query::parse("fail_rate=2")).is_err());
        assert!(build_spec(&l1, Kind::Producer, &Query::parse("count=abc")).is_err());
        assert!(build_spec(&l1, Kind::Accounts, &Query::default()).is_err());
        assert!(build_spec(&l1, Kind::Demo, &Query::parse("scenario=rpc-critic")).is_err());
        assert!(build_spec(&lab("lab2"), Kind::Consumer, &Query::parse("naive=1")).is_err());
    }

    #[test]
    fn accounts_faults() {
        let q = Query::parse("drop_rate=0.3&drop_next=2&disable_v2=1");
        let s = build_spec(&lab("lab2"), Kind::Accounts, &q).unwrap();
        let line = s.command_line();
        assert!(
            line.contains("-drop-rate 0.3")
                && line.contains("-drop-next 2")
                && line.contains("-disable-v2"),
            "{line}"
        );
    }

    #[test]
    fn demo_defaults_per_lab() {
        let s1 = build_spec(&lab("lab1"), Kind::Demo, &Query::default()).unwrap();
        let s2 = build_spec(&lab("lab2"), Kind::Demo, &Query::default()).unwrap();
        assert_eq!(s1.args, vec!["-s", "all"]);
        assert_eq!(s2.args, vec!["-s", "lab2"]);
    }

    #[test]
    fn lab3_replica_proxy_bench() {
        let l3 = lab("lab3");
        let r = build_spec(
            &l3,
            Kind::Replica,
            &Query::parse("index=2&latency_ms=2000&down=1"),
        )
        .unwrap();
        assert_eq!(r.name, "replica-2");
        let line = r.command_line();
        assert!(
            line.contains("BACKEND_ADDR=127.0.0.1:8092")
                && line.contains("BACKEND_LATENCY_MS=2000")
                && line.contains("BACKEND_DOWN=true"),
            "{line}"
        );
        assert!(build_spec(&l3, Kind::Replica, &Query::parse("index=4")).is_err());

        let p = build_spec(&l3, Kind::Proxy, &Query::parse("cache_ttl=0s&bypass=1")).unwrap();
        let line = p.command_line();
        assert!(
            line.contains("CACHE_TTL=0s") && line.contains("BYPASS_PROTECTION=true"),
            "{line}"
        );
        assert!(line.contains("http://127.0.0.1:8091,http://127.0.0.1:8092,http://127.0.0.1:8093"));
        assert!(build_spec(&l3, Kind::Proxy, &Query::parse("cache_ttl=1h")).is_err());

        let b = build_spec(&l3, Kind::Bench, &Query::parse("rate=200&duration=3")).unwrap();
        assert!(
            b.oneshot
                && b.command_line()
                    .contains("-bench -port 8190 -rate 200 -duration 3s")
        );

        // procesele lab. 1/2 nu au sens in lab. 3 si invers
        assert!(build_spec(&l3, Kind::Broker, &Query::default()).is_err());
        assert!(build_spec(&lab("lab1"), Kind::Proxy, &Query::default()).is_err());
    }

    #[test]
    fn lab3_build_has_two_parts() {
        let l3 = lab("lab3");
        assert_eq!(l3.binaries(), vec!["proxy", "backend", "demo"]);
        // fara folderul laborator_2 alaturi, compilarea replicilor e refuzata
        assert!(build_spec(&l3, Kind::Build, &Query::parse("part=backend")).is_err());
        let main = build_spec(&l3, Kind::Build, &Query::default()).unwrap();
        assert!(main.dir.is_none() && main.args.contains(&"./cmd/...".to_string()));
    }

    #[test]
    fn ports_per_kind_and_busy_detection() {
        let l3 = lab("lab3");
        assert_eq!(
            build_spec(&l3, Kind::Replica, &Query::parse("index=3"))
                .unwrap()
                .ports,
            vec![8093]
        );
        assert_eq!(
            build_spec(&lab("lab2"), Kind::Accounts, &Query::default())
                .unwrap()
                .ports,
            vec![7080, 7081]
        );
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        assert!(port_busy(port));
        drop(l);
        assert!(!port_busy(port));
    }

    #[test]
    fn names() {
        assert!(valid_name("c1") && valid_name("c-naiv_2"));
        assert!(
            !valid_name("")
                && !valid_name("a b")
                && !valid_name("../x")
                && !valid_name(&"x".repeat(25))
        );
    }
}
