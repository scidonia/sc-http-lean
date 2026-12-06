#!/usr/bin/env bash
# shellcheck disable=SC2034 # the HARNESS_* result variables are read by the sourcing script
#
# Reusable loopback harness for the interop suites.
#
# A sourcing script calls harness_init, installs these traps, and then starts servers with
# start_nghttpd or start_nginx:
#
#   trap harness_exit_trap EXIT
#   trap 'harness_signal_trap 2' INT
#   trap 'harness_signal_trap 15' TERM
#
# Every server binds 127.0.0.1 on a port chosen
# from the kernel's ephemeral range and is retried on a fresh port if it cannot bind. Each server
# writes its logs below the per-run temporary directory, and every started process is registered
# so the exit trap stops and reaps it. A process is unregistered as soon as it has been reaped, so
# a later signal cannot be delivered to an unrelated process that reused its pid.
#
# Readiness is iteration-bounded rather than open-ended and requires the launched process itself
# to own the listening socket for the endpoint. The kernel accepts a connection into the backlog
# of any listener on the port, so a bare connect cannot distinguish the launched server from an
# unrelated process that already occupied the port. A server that never serves is reported with
# its pid, address, port and probe count, and then stopped. harness_stop sends SIGTERM, polls for
# a bounded number of iterations, sends SIGKILL if the process is still running, and waits to reap
# it. No function asserts elapsed time.
#
# harness_cleanup stops every registered process and reports each one it could not stop; a failed
# pid stays registered and the per-run directory is kept so its logs remain available, and cleanup
# returns nonzero. harness_exit_trap preserves the caller's exit status and turns a failed
# cleanup into a nonzero exit. harness_signal_trap runs the same cleanup on INT or TERM and then
# exits nonzero, with 128+the signal as the status when cleanup succeeds. Both handlers clear the
# traps before cleaning up so a handler cannot re-enter itself.

HARNESS_ROOT=
HARNESS_PIDS=()
HARNESS_NAMES=()
HARNESS_NGHTTPD_PID=
HARNESS_NGHTTPD_PORT=
HARNESS_NGHTTPD_LOG=
HARNESS_NGINX_PID=
HARNESS_NGINX_PORT=
HARNESS_NGINX_LOG=

# Create the per-run directory tree and reset the process registry so a nested harness starts
# clean. Prints the directory path. Returns nonzero without touching any document-root, log or
# certificate path when the temporary directory cannot be created, so an empty HARNESS_ROOT can
# never be turned into /static, /logs or /certs by a caller.
harness_init() {
  local root
  HARNESS_ROOT=
  HARNESS_PIDS=()
  HARNESS_NAMES=()
  if ! root=$(mktemp -d "${TMPDIR:-/tmp}/interop-harness.XXXXXX"); then
    printf 'harness: cannot create the per-run temporary root below %s\n' "${TMPDIR:-/tmp}" >&2
    return 1
  fi
  if ! mkdir -p "$root/static" "$root/logs" "$root/certs"; then
    printf 'harness: cannot create the per-run directory tree below %s\n' "$root" >&2
    rm -rf "$root"
    return 1
  fi
  HARNESS_ROOT=$root
  printf '%s\n' "$HARNESS_ROOT"
}

# Print one port from the kernel's ephemeral range. A bind failure is detected by the caller,
# which retries on a fresh port.
harness_pick_port() {
  local low high
  if [[ -r /proc/sys/net/ipv4/ip_local_port_range ]]; then
    read -r low high </proc/sys/net/ipv4/ip_local_port_range
    printf '%s\n' "$((low + RANDOM % (high - low + 1)))"
  else
    printf '%s\n' "$((20000 + RANDOM % 40000))"
  fi
}

harness_register() {
  HARNESS_PIDS+=("$1")
  HARNESS_NAMES+=("$2")
}

# Forget a pid that has been waited for and is no longer running. Keeping only live children in
# the registry is what makes a later stop or exit trap safe after the kernel has reused the pid.
harness_unregister() {
  local pid=$1 i
  local -a pids=()
  local -a names=()
  for ((i = 0; i < ${#HARNESS_PIDS[@]}; i++)); do
    if [[ ${HARNESS_PIDS[$i]} == "$pid" ]]; then
      continue
    fi
    pids+=("${HARNESS_PIDS[$i]}")
    names+=("${HARNESS_NAMES[$i]}")
  done
  if ((${#pids[@]})); then
    HARNESS_PIDS=("${pids[@]}")
    HARNESS_NAMES=("${names[@]}")
  else
    HARNESS_PIDS=()
    HARNESS_NAMES=()
  fi
}

# True while pid exists and is not a zombie. Reading the state from /proc avoids reporting a
# killed child as running until it is waited for.
harness_process_running() {
  local pid=$1 stat rest
  if [[ ! -r /proc/$pid/stat ]]; then
    kill -0 "$pid" 2>/dev/null
    return
  fi
  stat=$(</proc/"$pid"/stat)
  rest=${stat##*) }
  [[ ${rest%% *} != Z ]]
}

# Print the inode of every socket descriptor held by pid.
harness_socket_inodes() {
  local pid=$1 fd link
  for fd in /proc/"$pid"/fd/*; do
    link=$(readlink -- "$fd" 2>/dev/null) || continue
    if [[ $link =~ ^socket:\[([0-9]+)\]$ ]]; then
      printf '%s\n' "${BASH_REMATCH[1]}"
    fi
  done
}

# Print the /proc/net/tcp key (little-endian address:port, both hex) of host:port, or fail when
# host is not an IPv4 literal in the dotted form the harness binds.
harness_endpoint_key() {
  local host=$1 port=$2
  if [[ $host =~ ^([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})$ ]]; then
    printf '%02X%02X%02X%02X:%04X\n' \
      "${BASH_REMATCH[4]}" "${BASH_REMATCH[3]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[1]}" "$port"
    return 0
  fi
  return 1
}

# True when pid itself holds a LISTEN socket for host:port. A connection can be accepted by any
# listener on the port, including one an unrelated process opened earlier, so readiness pairs
# this ownership check with the connection probe in harness_wait_tcp.
harness_owns_listener() {
  local pid=$1 host=$2 port=$3 inodes key
  inodes=$(harness_socket_inodes "$pid")
  [[ -n $inodes ]] || return 1
  if key=$(harness_endpoint_key "$host" "$port"); then
    :
  else
    key=
  fi
  awk -v key="$key" -v port="$(printf '%04X' "$port")" -v inodes="$inodes" '
    BEGIN {
      n = split(inodes, ids, "\n")
      for (i = 1; i <= n; i++) own[ids[i]] = 1
    }
    $4 == "0A" && ($10 in own) {
      if (key != "" ? $2 == key : $2 ~ (":" port "$")) found = 1
    }
    END { exit(found ? 0 : 1) }
  ' /proc/net/tcp
}

# Wait for pid to serve host:port. Readiness requires pid to be alive, to own the listening socket
# for the endpoint, and to accept a connection there, so an unrelated listener occupying the port
# is retried and then reported instead of being mistaken for the launched server. `attempts`
# bounds the number of probes and `delay` spaces them; readiness is a bounded poll, not a
# wall-clock assertion.
harness_wait_tcp() {
  local pid=$1 host=$2 port=$3 attempts=${4:-100} delay=${5:-0.05} i
  for ((i = 0; i < attempts; i++)); do
    if ! kill -0 "$pid" 2>/dev/null; then
      printf 'harness: server pid %s exited before accepting on %s:%s\n' "$pid" "$host" "$port" >&2
      return 1
    fi
    if harness_owns_listener "$pid" "$host" "$port" &&
      (exec 3<>"/dev/tcp/$host/$port") 2>/dev/null; then
      return 0
    fi
    sleep "$delay"
  done
  printf 'harness: server pid %s did not accept on %s:%s after %s probes\n' \
    "$pid" "$host" "$port" "$attempts" >&2
  return 1
}

# Stop pid: SIGTERM, a bounded poll, then SIGKILL if it is still running, and reap it. A pid that
# has been waited for is removed from the registry before returning.
harness_stop() {
  local pid=$1 name=${2:-server} i
  if ! kill -0 "$pid" 2>/dev/null; then
    wait "$pid" 2>/dev/null || true
    harness_unregister "$pid"
    return 0
  fi
  kill -TERM "$pid" 2>/dev/null || true
  for ((i = 0; i < 100; i++)); do
    if ! harness_process_running "$pid"; then
      break
    fi
    sleep 0.05
  done
  if harness_process_running "$pid"; then
    printf 'harness: %s pid %s ignored SIGTERM; sending SIGKILL\n' "$name" "$pid" >&2
    kill -KILL "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
  if harness_process_running "$pid"; then
    printf 'harness: %s pid %s survived SIGKILL\n' "$name" "$pid" >&2
    return 1
  fi
  harness_unregister "$pid"
  return 0
}

# Stop every registered process in reverse order, then remove the per-run directory. Every
# registered pid is attempted even when one cannot be stopped: the failure is reported, that pid
# stays registered (harness_stop unregisters only a process it reaped), and the per-run directory
# is kept so its logs remain available. Returns nonzero when any stop failed or the directory
# could not be removed. Safe to call more than once, from an EXIT trap, after a partial start, or
# after an explicit stop. The registry is copied first because harness_stop unregisters as it
# reaps.
harness_cleanup() {
  local i status=0 root=${HARNESS_ROOT:-}
  local -a pids=("${HARNESS_PIDS[@]}")
  local -a names=("${HARNESS_NAMES[@]}")
  for ((i = ${#pids[@]} - 1; i >= 0; i--)); do
    if ! harness_stop "${pids[$i]}" "${names[$i]}"; then
      printf 'harness: cleanup could not stop %s pid %s\n' \
        "${names[$i]}" "${pids[$i]}" >&2
      status=1
    fi
  done
  if ((status != 0)); then
    if [[ -n $root ]]; then
      printf 'harness: cleanup kept %s because a registered process is still running\n' \
        "$root" >&2
    fi
    return 1
  fi
  if [[ -n $root && -d $root ]]; then
    if ! rm -rf "$root"; then
      printf 'harness: cleanup could not remove the per-run directory %s\n' "$root" >&2
      return 1
    fi
  fi
  HARNESS_ROOT=
  return 0
}

# EXIT trap: clean up while preserving the status the caller was already exiting with, and make a
# failed cleanup visible as a nonzero exit. Clears its own traps before exiting so the handler
# cannot re-enter.
harness_exit_trap() {
  local status=$?
  trap - EXIT INT TERM
  if ! harness_cleanup; then
    if ((status == 0)); then
      status=1
    fi
  fi
  exit "$status"
}

# INT/TERM trap: clean up and terminate. Terminates with 128+the signal when cleanup succeeds and
# with 1 when it does not, so the handler never returns control to a script whose paths have been
# cleared. Clears its own traps before exiting so the handler cannot re-enter.
harness_signal_trap() {
  local signal=$1 status
  trap - EXIT INT TERM
  status=$((128 + signal))
  if ! harness_cleanup; then
    status=1
  fi
  exit "$status"
}

# Generate a temporary CA and a leaf for localhost and 127.0.0.1 below dir. Prints nothing; the
# certificates are dir/ca.crt, dir/server.crt and dir/server.key.
harness_generate_certificates() {
  local dir=$1 log=$1/openssl.log
  mkdir -p "$dir"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 \
    -keyout "$dir/ca.key" -out "$dir/ca.crt" -days 1 \
    -subj '/CN=interop harness CA' \
    -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    >"$log" 2>&1
  openssl req -newkey rsa:2048 -nodes -sha256 \
    -keyout "$dir/server.key" -out "$dir/server.csr" \
    -subj '/CN=localhost' \
    >>"$log" 2>&1
  cat >"$dir/server.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1
EOF
  openssl x509 -req -in "$dir/server.csr" \
    -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial \
    -out "$dir/server.crt" -days 1 -sha256 -extfile "$dir/server.ext" \
    >>"$log" 2>&1
  chmod 600 "$dir/ca.key" "$dir/server.key"
}

# Start nghttpd without TLS (h2c) serving root. On success HARNESS_NGHTTPD_PID,
# HARNESS_NGHTTPD_PORT and HARNESS_NGHTTPD_LOG hold the process, its port and its captured log.
start_nghttpd() {
  local root=$1 logdir=$2 attempts=${3:-20} attempt port log pid
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    port=$(harness_pick_port)
    log="$logdir/nghttpd-$attempt.log"
    nghttpd -v --no-tls -a 127.0.0.1 "$port" -d "$root" >"$log" 2>&1 &
    pid=$!
    harness_register "$pid" nghttpd
    if harness_wait_tcp "$pid" 127.0.0.1 "$port" 20 0.05; then
      HARNESS_NGHTTPD_PID=$pid
      HARNESS_NGHTTPD_PORT=$port
      HARNESS_NGHTTPD_LOG=$log
      return 0
    fi
    if ! harness_stop "$pid" nghttpd; then
      printf 'harness: nghttpd pid %s could not be stopped after a failed start; aborting\n' \
        "$pid" >&2
      return 1
    fi
  done
  printf 'harness: nghttpd could not bind on 127.0.0.1 after %s attempts\n' "$attempts" >&2
  return 1
}

# Start nginx with TLS serving root on a dynamically chosen loopback port, using the certificate
# pair below certs and writing its logs below logdir. On success HARNESS_NGINX_PID,
# HARNESS_NGINX_PORT and HARNESS_NGINX_LOG hold the process, its port and its error log.
start_nginx() {
  local root=$1 certs=$2 logdir=$3 attempts=${4:-20} attempt port prefix conf pid
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    port=$(harness_pick_port)
    prefix="$logdir/nginx-$attempt"
    conf="$prefix/nginx.conf"
    mkdir -p "$prefix"
    cat >"$conf" <<EOF
pid $prefix/nginx.pid;
error_log $prefix/error.log info;
events {
  worker_connections 64;
}
http {
  access_log $prefix/access.log;
  server {
    listen 127.0.0.1:$port ssl;
    server_name localhost;
    ssl_certificate $certs/server.crt;
    ssl_certificate_key $certs/server.key;
    root $root;
    location / {
      try_files \$uri =404;
    }
  }
}
EOF
    nginx -p "$prefix" -c "$conf" -g 'daemon off;' >"$prefix/nginx.out" 2>"$prefix/nginx.err" &
    pid=$!
    harness_register "$pid" nginx
    if harness_wait_tcp "$pid" 127.0.0.1 "$port" 20 0.05; then
      HARNESS_NGINX_PID=$pid
      HARNESS_NGINX_PORT=$port
      HARNESS_NGINX_LOG=$prefix/error.log
      return 0
    fi
    if ! harness_stop "$pid" nginx; then
      printf 'harness: nginx pid %s could not be stopped after a failed start; aborting\n' \
        "$pid" >&2
      return 1
    fi
  done
  printf 'harness: nginx could not bind on 127.0.0.1 after %s attempts\n' "$attempts" >&2
  return 1
}
