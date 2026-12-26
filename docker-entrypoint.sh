#!/bin/sh
# Starts ergosphere as the unprivileged `ergosphere` user, with read access to the Pi-hole files.
#
# Pi-hole keeps gravity.db and pihole.toml readable by its own group only (mode 0640), and that
# group's ID depends on the setup (1000 in the official image). The container starts as root, gives
# the ergosphere user the group that owns the watched files, and drops privileges before running
# ergosphere. Run with `--user` to skip this; the files must then be readable by that user, e.g.
# through `--group-add`.
set -e

APP_USER="ergosphere"
CONFIG_FILE="/home/$APP_USER/.config/ergosphere/config.toml"
WATCH_DIR="${ERGOSPHERE_DAEMON__WATCH_DIRECTORY:-/etc/pihole}"

if [ "$(id -u)" != "0" ]; then
    exec "$@"
fi

# Group IDs owning the watch directory and the state files. The files may not exist yet if Pi-hole
# is still starting, so the directory's group counts too.
gids=""
for path in "$WATCH_DIR" "$WATCH_DIR/gravity.db" "$WATCH_DIR/pihole.toml"; do
    [ -e "$path" ] || continue
    gid="$(stat -c %g "$path")"
    case " $gids " in *" $gid "*) continue ;; esac
    gids="$gids $gid"
done

for gid in $gids; do
    # Never hand out root's group.
    [ "$gid" = "0" ] && continue

    group="$(awk -F: -v gid="$gid" '$3 == gid { print $1; exit }' /etc/group)"
    if [ -z "$group" ]; then
        group="pihole-$gid"
        addgroup -g "$gid" "$group"
    fi
    addgroup "$APP_USER" "$group" 2>/dev/null || true
    echo "[+] Granted read access to $WATCH_DIR through group $group ($gid)."
done

if [ -s "$CONFIG_FILE" ] && ! su-exec "$APP_USER" test -r "$CONFIG_FILE"; then
    echo "[!] $CONFIG_FILE is not readable by the $APP_USER user (uid $(id -u "$APP_USER"))." >&2
    echo "    Make the mounted file readable by that user, or configure ergosphere through" >&2
    echo "    ERGOSPHERE_* environment variables instead." >&2
fi

exec su-exec "$APP_USER" "$@"
