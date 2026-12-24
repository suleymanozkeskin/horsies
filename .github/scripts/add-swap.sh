#!/usr/bin/env bash
# Adds swap space to a GitHub runner, for the compile of the core with its tests.
#
# That one rustc process takes up to 16,698 MiB of memory (rustc 1.95.0, debug information as line tables only), and a
# runner has 16 GB in all. Without more swap the runner ends the step with exit code 143.
#
# The size, 16 GiB, is the whole peak of the compile once more, so the compile fits also while the database server and
# cargo hold memory. A larger size changes nothing; a smaller one can end the step again.
set -euo pipefail

readonly swap_file=/swap-for-compile
readonly swap_size=16G

df -h /
sudo fallocate -l "$swap_size" "$swap_file"
sudo chmod 600 "$swap_file"
sudo mkswap "$swap_file"
sudo swapon "$swap_file"
free -m
