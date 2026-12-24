#!/bin/bash
# Installs a package on a new Debian with systemd, in a container:  packaging/test-install.sh <12|13> <package>
# It starts at the package's own installer: install.sh itself needs a published release.
set -euo pipefail
debian=$1 package=$(realpath "$2") name=install-test-$1
version=$(basename "$package"); version=${version#adsb-dashboard-}; version=${version%-linux-*}
printf 'FROM debian:%s\nRUN apt-get update -qq && apt-get install -y -qq systemd systemd-sysv curl python3 ca-certificates\nCMD ["/sbin/init"]\n' "$debian" |
  docker build -q -t "$name" - > /dev/null
docker rm -f "$name" > /dev/null 2>&1 || true
docker run -d --name "$name" --privileged --cgroupns=host -v /sys/fs/cgroup:/sys/fs/cgroup:rw --tmpfs /run -v "$package:/package.tar.gz:ro" "$name" > /dev/null
trap 'docker logs "$name" | tail -5; docker exec "$name" journalctl -u adsb-dashboard --no-pager -n 30 || true; docker rm -f "$name" > /dev/null' EXIT
sleep 5
docker exec -e V="$version" "$name" bash -euc '
  unpack() { mkdir -p /usr/local/lib/adsb-dashboard/.new; tar xzf /package.tar.gz -C /usr/local/lib/adsb-dashboard/.new; }
  run() { d=/usr/local/lib/adsb-dashboard/.new/adsb-dashboard-$V; $d/python/bin/python3 -I $d/manager.py install "$@"; }
  unpack; run --receiver localhost:30005 --location 52.33,4.71 --country Netherlands
  adsb-dashboard status
  before=$(systemctl show -p MainPID --value adsb-dashboard)
  unpack; run
  test "$before" = "$(systemctl show -p MainPID --value adsb-dashboard)"
  adsb-dashboard reset-password
  adsb-dashboard uninstall
  test -s /var/lib/adsb-dashboard/data/adsb.db; ! id adsb; ! test -e /usr/local/lib/adsb-dashboard/current
  unpack; run; adsb-dashboard uninstall --delete-data --yes; ! test -e /var/lib/adsb-dashboard'
trap 'docker rm -f "$name" > /dev/null' EXIT
echo "Debian $debian: passed"
