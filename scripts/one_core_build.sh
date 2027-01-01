# CORE: the packages and the features of the one build of the core that several commands share. Source it in bash.
#
# Cargo compiles a crate again for each other set of features, and the set comes from all packages of a command together. So
# each command names all of them and the same features. scripts/write_generated_files.sh builds them, and
# scripts/core_integration_tests.sh runs a program of the same build.
# shellcheck shell=bash disable=SC2034  # the script that sources this file reads it
CORE=(--locked -p perennial-core -p perennial-core-model -p perennial-core-telemetry -p perennial-engine -p perennial-codegen
  -p perennial-typescript-codegen -p perennial-contract-check
  --features "perennial-engine/tokio-postgres,perennial-engine/sqlx,perennial-core/web,perennial-core/metrics-endpoint")
