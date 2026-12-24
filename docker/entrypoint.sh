#!/bin/sh
# Starts the dashboard. With a word after it, such as restore-database, it runs that command instead.
[ $# = 0 ] || exec adsb-dashboard "$@"
exec .venv/bin/python3 serve.py
