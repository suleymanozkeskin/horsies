-- Client-family-isolated databases for multi-client fault rows (L37).
-- Python, Rust, and TypeScript clients never share a database.
CREATE DATABASE perennial_faults_rust OWNER perennial;
CREATE DATABASE perennial_faults_ts OWNER perennial;
