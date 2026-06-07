#!/usr/bin/env bash
# demo.sh — exercise the 2-agent sync. Drop files into agent-a's volume
# and verify they appear in agent-b's volume (and vice versa).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
A_DIR="$ROOT/demo/a/data"
B_DIR="$ROOT/demo/b/data"

if [[ ! -d "$A_DIR" || ! -d "$B_DIR" ]]; then
  echo "demo dirs not found. cd $ROOT and run: docker compose up -d --build" >&2
  exit 1
fi

# Sanity-check the stack is running.
if ! docker compose -f "$ROOT/docker-compose.yml" ps --status running --quiet agent-a >/dev/null 2>&1; then
  echo "agents not running. start them with: cd $ROOT && docker compose up -d --build" >&2
  exit 1
fi

wait_for_path () {
  local path="$1"
  local want_present="${2:-yes}"
  local deadline=$((SECONDS + 20))
  while (( SECONDS < deadline )); do
    if [[ "$want_present" == "yes" && -e "$path" ]]; then return 0; fi
    if [[ "$want_present" == "no"  && ! -e "$path" ]]; then return 0; fi
    sleep 0.5
  done
  echo "timeout waiting for $path (want_present=$want_present)" >&2
  return 1
}

assert_match () {
  local p1="$1" p2="$2"
  if ! cmp -s "$p1" "$p2"; then
    echo "MISMATCH between $p1 and $p2" >&2
    diff "$p1" "$p2" || true
    return 1
  fi
}

step () { printf "\n\033[1;36m›\033[0m %s\n" "$*"; }

step "1) Create a small text file on agent-a"
echo "hello from agent A at $(date)" > "$A_DIR/hello.txt"
wait_for_path "$B_DIR/hello.txt"
assert_match "$A_DIR/hello.txt" "$B_DIR/hello.txt"
echo "✓ hello.txt synced A → B"

step "2) Create a larger binary file (1 MB random)"
dd if=/dev/urandom of="$A_DIR/blob.bin" bs=1024 count=1024 status=none
wait_for_path "$B_DIR/blob.bin"
sleep 1 # let the upload finish
assert_match "$A_DIR/blob.bin" "$B_DIR/blob.bin"
echo "✓ blob.bin (1 MB) synced A → B"

step "3) Modify hello.txt on agent-a"
echo "second line written at $(date)" >> "$A_DIR/hello.txt"
# Wait for modification by polling cmp
deadline=$((SECONDS + 20))
while (( SECONDS < deadline )); do
  if cmp -s "$A_DIR/hello.txt" "$B_DIR/hello.txt"; then break; fi
  sleep 0.5
done
assert_match "$A_DIR/hello.txt" "$B_DIR/hello.txt"
echo "✓ modify synced A → B"

step "4) Create a file on agent-b (reverse direction)"
echo "reply from agent B at $(date)" > "$B_DIR/reply.txt"
wait_for_path "$A_DIR/reply.txt"
assert_match "$B_DIR/reply.txt" "$A_DIR/reply.txt"
echo "✓ reply.txt synced B → A"

step "5) Delete a file on agent-a"
rm "$A_DIR/blob.bin"
wait_for_path "$B_DIR/blob.bin" no
echo "✓ delete synced A → B"

step "6) Rename hello.txt → greeting.txt on agent-a"
mv "$A_DIR/hello.txt" "$A_DIR/greeting.txt"
wait_for_path "$A_DIR/greeting.txt" yes
wait_for_path "$B_DIR/greeting.txt" yes
wait_for_path "$B_DIR/hello.txt" no
assert_match "$A_DIR/greeting.txt" "$B_DIR/greeting.txt"
echo "✓ rename synced A → B"

step "All demo scenarios passed"
