//! The floor lists of the body scan, by kind of mistake. Python entries are qualified names after the
//! name of the head is resolved to its object. TypeScript entries are global
//! paths. A Rust entry `Type::f` matches any path that ends with these two
//! segments.

#![deny(
    clippy::too_many_lines,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::Entry::{Form, Path};
use crate::{Entry, Floor, LanguageFloors};

pub const CLOCK_PYTHON: &[Entry] = &[
    Path("time.time"),
    Path("time.time_ns"),
    Path("time.monotonic"),
    Path("time.monotonic_ns"),
    Path("time.perf_counter"),
    Path("time.perf_counter_ns"),
    Path("datetime.datetime.now"),
    Path("datetime.datetime.utcnow"),
    Path("datetime.datetime.today"),
    Path("datetime.date.today"),
];
pub const CLOCK_TYPESCRIPT: &[Entry] = &[
    Path("Date.now"),
    Form("`new Date()` with no argument"),
    Path("Date"),
    Path("performance.now"),
    Path("process.hrtime"),
    Path("process.hrtime.bigint"),
    Path("Temporal.Now.*"),
];
pub const CLOCK_RUST: &[Entry] = &[
    Path("SystemTime::now"),
    Path("Instant::now"),
    Path("Utc::now"),
    Path("Local::now"),
    Path("OffsetDateTime::now_utc"),
    Path("OffsetDateTime::now_local"),
    Path("Timestamp::now"),
    Path("Zoned::now"),
];
pub const CLOCK: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(CLOCK_PYTHON),
    typescript: Floor::Refuses(CLOCK_TYPESCRIPT),
    rust: Floor::Refuses(CLOCK_RUST),
};

pub const RANDOMNESS: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(&[
        Path("random.*"),
        Path("secrets.*"),
        Path("os.urandom"),
        Path("uuid.uuid1"),
        Path("uuid.uuid4"),
    ]),
    typescript: Floor::Refuses(&[
        Path("Math.random"),
        Path("crypto.randomUUID"),
        Path("crypto.getRandomValues"),
        Path("crypto.randomBytes"),
        Path("crypto.randomInt"),
    ]),
    rust: Floor::Refuses(&[
        Path("rand::random"),
        Path("rand::thread_rng"),
        Path("rand::rng"),
        Path("Uuid::new_v4"),
        Path("Uuid::now_v7"),
        Path("OsRng"),
        Path("getrandom::*"),
        Path("RandomState::new"),
    ]),
};

pub const NETWORK_PYTHON: &[Entry] = &[
    Path("urllib.*"),
    Path("http.*"),
    Path("socket.*"),
    Path("httpx.*"),
    Path("requests.*"),
    Path("aiohttp.*"),
    Path("websockets.*"),
];
pub const NETWORK_TYPESCRIPT: &[Entry] = &[
    Path("fetch"),
    Form("`new WebSocket()`"),
    Form("`new XMLHttpRequest()`"),
    Path("http.request"),
    Path("http.get"),
    Path("https.request"),
    Path("https.get"),
    Path("net.connect"),
    Path("net.createConnection"),
    Path("dgram.createSocket"),
];
pub const NETWORK_RUST: &[Entry] = &[
    Path("reqwest::*"),
    Path("TcpStream::connect"),
    Path("TcpListener::bind"),
    Path("UdpSocket::bind"),
    Path("hyper::*"),
    Path("ureq::*"),
    Path("tokio::net::*"),
];
pub const NETWORK: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(NETWORK_PYTHON),
    typescript: Floor::Refuses(NETWORK_TYPESCRIPT),
    rust: Floor::Refuses(NETWORK_RUST),
};

pub const DATABASE_PYTHON: &[Entry] = &[
    Path("asyncpg.*"),
    Path("psycopg.*"),
    Path("psycopg2.*"),
    Path("sqlite3.*"),
    Path("sqlalchemy.*"),
];
pub const DATABASE_TYPESCRIPT: &[Entry] = &[
    Form("`new pg.Pool()`"),
    Form("`new pg.Client()`"),
    Path("postgres"),
    Form("`new PrismaClient()`"),
];
pub const DATABASE_RUST: &[Entry] = &[
    Path("sqlx::*"),
    Path("tokio_postgres::*"),
    Path("postgres::*"),
    Path("diesel::*"),
    Path("rusqlite::*"),
];
pub const DATABASE: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(DATABASE_PYTHON),
    typescript: Floor::Refuses(DATABASE_TYPESCRIPT),
    rust: Floor::Refuses(DATABASE_RUST),
};

pub const ENVIRONMENT: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(&[Path("os.environ"), Path("os.environb"), Path("os.getenv")]),
    typescript: Floor::Refuses(&[Path("process.env"), Path("Bun.env"), Path("Deno.env")]),
    rust: Floor::Refuses(&[
        Path("env::var"),
        Path("env::var_os"),
        Path("env::vars"),
        Path("env::vars_os"),
    ]),
};

pub const FILE_PYTHON: &[Entry] = &[
    Path("open"),
    Path("os.listdir"),
    Path("os.scandir"),
    Path("os.remove"),
    Path("os.unlink"),
    Path("os.mkdir"),
    Path("os.makedirs"),
    Form("a read or write method on a `pathlib.Path(..)` written in place"),
];
pub const FILE_TYPESCRIPT: &[Entry] = &[
    Path("fs.*"),
    Path("fsPromises.*"),
    Path("Bun.file"),
    Path("Bun.write"),
];
pub const FILE_RUST: &[Entry] = &[
    Path("std::fs::*"),
    Path("tokio::fs::*"),
    Path("File::open"),
    Path("File::create"),
    Path("OpenOptions::new"),
];
pub const FILE: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(FILE_PYTHON),
    typescript: Floor::Refuses(FILE_TYPESCRIPT),
    rust: Floor::Refuses(FILE_RUST),
};

pub const CONCURRENCY: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(&[
        Path("asyncio.create_task"),
        Path("asyncio.gather"),
        Path("asyncio.wait"),
        Path("asyncio.wait_for"),
        Path("asyncio.sleep"),
        Path("asyncio.ensure_future"),
        Path("asyncio.TaskGroup"),
        Path("asyncio.timeout"),
        Path("asyncio.timeout_at"),
        Path("asyncio.shield"),
        Path("asyncio.as_completed"),
        Path("asyncio.to_thread"),
        Path("threading.Thread"),
        Path("concurrent.futures.ThreadPoolExecutor"),
        Path("concurrent.futures.ProcessPoolExecutor"),
    ]),
    typescript: Floor::Refuses(&[
        Path("Promise.all"),
        Path("Promise.allSettled"),
        Path("Promise.race"),
        Path("Promise.any"),
        Path("setTimeout"),
        Path("setInterval"),
        Path("setImmediate"),
        Path("queueMicrotask"),
        Form("`new Worker()`"),
    ]),
    rust: Floor::Refuses(&[
        Path("tokio::spawn"),
        Path("spawn_blocking"),
        Path("thread::spawn"),
        Path("thread::scope"),
        Path("join!"),
        Path("try_join!"),
        Path("select!"),
        Path("join_all"),
        Path("tokio::time::sleep"),
        Path("rayon::*"),
    ]),
};

pub const UNORDERED_ITERATION: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(&[Form(
        "a `for` or a comprehension `for` over a set display, a set comprehension, `set(..)` or `frozenset(..)`",
    )]),
    typescript: Floor::NotAMistake,
    rust: Floor::Refuses(&[Form(
        "a `for` over `HashSet::from(..)`, `HashMap::from(..)` or `.collect::<HashSet<_>>()`; a value whose type is a `HashMap`, a `HashSet`, their iterators or a std adapter over them, where the type is known exactly",
    )]),
};

pub const SWALLOWED_SUSPEND: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(&[
        Form("`except:`"),
        Form("`except BaseException`, also in a tuple and in `except*`"),
        Path("contextlib.suppress(BaseException)"),
    ]),
    typescript: Floor::NotAMistake,
    rust: Floor::Refuses(&[Path("catch_unwind")]),
};

pub const RECORD_CALLS_PERENNIAL: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(&[Form("a call on the context parameter"), Path("perennial.*")]),
    typescript: Floor::Refuses(&[Form("a call on the context parameter")]),
    rust: Floor::Refuses(&[
        Form("a call on the context parameter"),
        Path("perennial::*"),
    ]),
};

/// The record compute does file, network or database work: the three lists together.
pub const RECORD_IO: LanguageFloors = LanguageFloors {
    python: Floor::Refuses(&[
        Path("urllib.*"),
        Path("http.*"),
        Path("socket.*"),
        Path("httpx.*"),
        Path("requests.*"),
        Path("aiohttp.*"),
        Path("websockets.*"),
        Path("asyncpg.*"),
        Path("psycopg.*"),
        Path("psycopg2.*"),
        Path("sqlite3.*"),
        Path("sqlalchemy.*"),
        Path("open"),
        Path("os.listdir"),
        Path("os.scandir"),
        Path("os.remove"),
        Path("os.unlink"),
        Path("os.mkdir"),
        Path("os.makedirs"),
        Form("a read or write method on a `pathlib.Path(..)` written in place"),
    ]),
    typescript: Floor::Refuses(&[
        Path("fetch"),
        Form("`new WebSocket()`"),
        Form("`new XMLHttpRequest()`"),
        Path("http.request"),
        Path("http.get"),
        Path("https.request"),
        Path("https.get"),
        Path("net.connect"),
        Path("net.createConnection"),
        Path("dgram.createSocket"),
        Form("`new pg.Pool()`"),
        Form("`new pg.Client()`"),
        Path("postgres"),
        Form("`new PrismaClient()`"),
        Path("fs.*"),
        Path("fsPromises.*"),
        Path("Bun.file"),
        Path("Bun.write"),
    ]),
    rust: Floor::Refuses(&[
        Path("reqwest::*"),
        Path("TcpStream::connect"),
        Path("TcpListener::bind"),
        Path("UdpSocket::bind"),
        Path("hyper::*"),
        Path("ureq::*"),
        Path("tokio::net::*"),
        Path("sqlx::*"),
        Path("tokio_postgres::*"),
        Path("postgres::*"),
        Path("diesel::*"),
        Path("rusqlite::*"),
        Path("std::fs::*"),
        Path("tokio::fs::*"),
        Path("File::open"),
        Path("File::create"),
        Path("OpenOptions::new"),
    ]),
};
