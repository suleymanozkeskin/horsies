-- Client-family-isolated databases for multi-client fault rows (L37).
-- Python, Rust, and TypeScript clients never share a database.
CREATE DATABASE horsies_faults_rust OWNER horsies;
CREATE DATABASE horsies_faults_ts OWNER horsies;
