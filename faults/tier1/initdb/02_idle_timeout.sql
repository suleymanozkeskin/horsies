-- The fault harness idle-in-transaction timeout: 30 s, below the default worker wake_up_time_limit of 60 s.
-- The server setting stays untouched; each database gets the value with ALTER DATABASE ... SET.
ALTER DATABASE perennial_faults SET idle_in_transaction_session_timeout = '30s';
ALTER DATABASE perennial_faults_rust SET idle_in_transaction_session_timeout = '30s';
ALTER DATABASE perennial_faults_ts SET idle_in_transaction_session_timeout = '30s';
