#!/usr/bin/env bash
set -e

# на всякий случай создаём папку, если путь относительный
mkdir -p "${DATA_DIR:-./data}"

python -u bot.py
