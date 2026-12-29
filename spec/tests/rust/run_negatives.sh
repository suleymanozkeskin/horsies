#!/bin/zsh
# Checks the control (no feature: must pass) and each negative case alone (must fail), inside one hold of the Mac
# Rust build lock. Usage: run_negatives.sh <target dir> <result file>. The result file gets one line per case:
# `<case> <exit code> <first error line>`.
set -u
here=${0:A:h}
target=$1
result=$2
cases=(${(f)"$(sed -n 's/^\([a-z0-9_]*\) = \[\]$/\1/p' "$here/Cargo.toml")"})
inner=$(mktemp -t perennial-negatives)
cat > "$inner" <<INNER
#!/bin/zsh
cd "$here" || exit 2
: > "$result"
# The floors of a build on this Mac, checked after the lock is taken: 4 GiB of free disk, 20 % of free memory.
avail=\$(df -k / | awk 'NR==2 {print \$4}')
free=\$(memory_pressure | awk -F': ' '/free percentage/ {gsub("%","",\$2); print \$2}')
if [ "\$avail" -lt 4194304 ] || [ "\$free" -lt 20 ]; then echo "under the floor: disk \$avail KiB, memory \$free %" >> "$result"; exit 3; fi
log=\$(mktemp -t perennial-negative-case)
CARGO_TARGET_DIR="$target" CARGO_BUILD_JOBS=2 cargo check --offline > "\$log" 2>&1
echo "control \$? \$(grep -m1 -E '^(error|warning)' "\$log")" >> "$result"
for case in ${cases[@]}; do
  CARGO_TARGET_DIR="$target" CARGO_BUILD_JOBS=2 cargo check --offline --features "\$case" > "\$log" 2>&1
  echo "\$case \$? \$(grep -m1 -E '^error' "\$log")" >> "$result"
done
rm -f "\$log"
INNER
chmod +x "$inner"
mac-rust-lock -- "$inner"
code=$?
rm -f "$inner"
exit $code
