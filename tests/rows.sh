#!/bin/bash
# Runs rows 1-13 of the term project (Details 1 §5.4 and Details 2 §4).
# Usage, from the repository root on Ubuntu:  bash tests/rows.sh

P=5000
C="./client 127.0.0.1 $P"
PASS=0
FAIL=0

ok()  { echo "  PASS  row $1: $2"; PASS=$((PASS + 1)); }
bad() { echo "  FAIL  row $1: $2"; FAIL=$((FAIL + 1)); }
check() { if [ "$3" = "$4" ]; then ok "$1" "$2"; else bad "$1" "$2 (expected '$4', got '$3')"; fi; }
first() { head -1; }

start_all() {
    ./server $P > /tmp/rows_server.log 2>&1 &
    SP=$!
    sleep 0.5
    ./worker 127.0.0.1 $P ${1:-1} > /tmp/rows_worker.log 2>&1 &
    WP=$!
    sleep 0.5
}

stop_all() {
    kill -TERM $WP $SP 2>/dev/null
    wait $WP $SP 2>/dev/null
}

pkill -x server 2>/dev/null
pkill -x worker 2>/dev/null
rm -f jobs.log
rm -rf out

echo "== row 1: build and start"
make > /dev/null 2>&1 && [ -x server ] && [ -x worker ] && [ -x client ] \
    && ok 1 "make builds server, worker, client" || bad 1 "make"
start_all 1
grep -q "^server: listening on port $P" /tmp/rows_server.log && ok 1 "server start line" || bad 1 "server start line"
grep -q "^worker: connected to 127.0.0.1:$P, K=1" /tmp/rows_worker.log && ok 1 "worker start line" || bad 1 "worker start line"

echo "== row 2: echo hello"
id=$($C submit "echo hello" 10 | first)
sleep 2
check 2 "status" "$($C status $id | first)" "$id DONE 0"
check 2 "fetch" "$($C fetch $id)" "hello"

echo "== row 3: exit codes"
a=$($C submit "exit 3" 10 | first)
b=$($C submit "ls /nonexistent" 10 | first)
sleep 2
check 3 "exit 3" "$($C status $a | first)" "$a DONE 3"
check 3 "ls /nonexistent" "$($C status $b | first)" "$b DONE 2"
$C fetch $b | grep -q "No such file" && ok 3 "fetch contains 'No such file'" || bad 3 "fetch contains 'No such file'"

echo "== row 4: timeout"
id=$($C submit "sleep 100" 2 | first)
sleep 4
check 4 "status" "$($C status $id | first)" "$id KILLED TIMEOUT"
pgrep -xf "sleep 100" > /dev/null && bad 4 "sleep 100 still running" || ok 4 "pgrep finds nothing"

echo "== row 5: cancel"
id=$($C submit "sleep 30" 60 | first)
sleep 1
check 5 "running" "$($C status $id | first)" "$id RUNNING"
check 5 "cancel" "$($C cancel $id | first)" "$id CANCELLED"
check 5 "status" "$($C status $id | first)" "$id CANCELLED"
sleep 0.3
pgrep -xf "sleep 30" > /dev/null && bad 5 "sleep 30 still running" || ok 5 "nothing running"

echo "== row 6: K = 1"
x1=$($C submit "sleep 3" 10 | first)
x2=$($C submit "sleep 3" 10 | first)
x3=$($C submit "sleep 3" 10 | first)
max=0
for i in $(seq 1 24); do
    c=$(pgrep -xfc "sleep 3")
    [ "$c" -gt "$max" ] && max=$c
    s1=$($C status $x1 | first); s2=$($C status $x2 | first); s3=$($C status $x3 | first)
    [ "$s1 $s2 $s3" = "$x1 DONE 0 $x2 DONE 0 $x3 DONE 0" ] && break
    sleep 0.5
done
[ "$max" -le 1 ] && ok 6 "never more than 1 at once" || bad 6 "$max at once"
[ "$s1 $s2 $s3" = "$x1 DONE 0 $x2 DONE 0 $x3 DONE 0" ] && ok 6 "all three DONE 0" || bad 6 "not all DONE"

echo "== row 7: eight clients at once"
pids=""
for i in 1 2 3 4 5 6 7 8; do
    $C submit "sleep 2" 10 > /tmp/rows_id$i &
    pids="$pids $!"
done
wait $pids
n=$(cat /tmp/rows_id* | sort -u | grep -c .)
[ "$n" -eq 8 ] && ok 7 "eight different ids" || bad 7 "$n different ids"
done8=0
for t in $(seq 1 25); do
    done8=0
    for i in 1 2 3 4 5 6 7 8; do
        [ "$($C status $(cat /tmp/rows_id$i) | first)" = "$(cat /tmp/rows_id$i) DONE 0" ] && done8=$((done8 + 1))
    done
    [ "$done8" -eq 8 ] && break
    sleep 1
done
[ "$done8" -eq 8 ] && ok 7 "all eight DONE 0 within 25 s" || bad 7 "$done8 of 8 DONE"
rm -f /tmp/rows_id*

echo "== row 8: a silent client"
nc 127.0.0.1 $P > /dev/null &
NCP=$!
sleep 0.3
id=$(timeout 2 $C submit "echo x" 10 | first)
case "$id" in T*-*) ok 8 "submit got an id ($id)";; *) bad 8 "no id within 2 s";; esac
kill $NCP 2>/dev/null

echo "== row 9: unknown id"
out=$($C status T13-99999 | first)
$C status T13-99999 > /dev/null; rc=$?
check 9 "status" "$out" "T13-99999 UNKNOWN"
check 9 "exit code" "$rc" "2"

echo "== row 10: zombies"
sleep 1
z=$(ps -o pid,ppid,stat,comm --ppid $WP | awk 'NR > 1 && $3 ~ /Z/' | wc -l)
[ "$z" -eq 0 ] && ok 10 "no zombies" || bad 10 "$z zombies"

echo "== row 11: descriptors"
fs1=$(ls /proc/$SP/fd | wc -l); fw1=$(ls /proc/$WP/fd | wc -l)
for i in $(seq 1 100); do $C submit "echo hi" 10 > /dev/null; done
sleep 3
fs2=$(ls /proc/$SP/fd | wc -l); fw2=$(ls /proc/$WP/fd | wc -l)
check 11 "server fds" "$fs2" "$fs1"
check 11 "worker fds" "$fw2" "$fw1"

echo "== row 12: SIGTERM"
id=$($C submit "sleep 30" 60 | first)
sleep 1
kill -TERM $WP
sleep 2
check 12 "status" "$($C status $id | first)" "$id KILLED SIGNAL 9"
pgrep -xf "sleep 30" > /dev/null && bad 12 "sleep 30 still running" || ok 12 "nothing running"
kill -0 $WP 2>/dev/null && bad 12 "worker still alive" || ok 12 "worker exited"
kill -TERM $SP
for i in $(seq 1 40); do kill -0 $SP 2>/dev/null || break; sleep 0.05; done
kill -0 $SP 2>/dev/null && bad 12 "server still alive after 2 s" || ok 12 "server exited within 2 s"
./server $P > /tmp/rows_server2.log 2>&1 &
SP=$!
sleep 0.5
grep -q "Address already in use" /tmp/rows_server2.log && bad 12 "Address already in use" || ok 12 "new server started"
kill -TERM $SP 2>/dev/null
wait $SP 2>/dev/null

echo "== row 13: kill -9 and restart"
rm -f jobs.log
rm -rf out
start_all 1
A=$($C submit "echo a" 10 | first)
sleep 2
B=$($C submit "sleep 4" 20 | first)
CC=$($C submit "echo c" 10 | first)
sleep 1
kill -9 $SP
kill -TERM $WP 2>/dev/null
wait $SP $WP 2>/dev/null
start_all 1
sleep 12
check 13 "A" "$($C status $A | first)" "$A DONE 0"
check 13 "B" "$($C status $B | first)" "$B DONE 0"
check 13 "C" "$($C status $CC | first)" "$CC DONE 0"
check 13 "fetch A" "$($C fetch $A)" "a"
check 13 "fetch C" "$($C fetch $CC)" "c"
D=$($C submit "echo d" 10 | first)
[ -n "$D" ] && [ "$D" != "$A" ] && [ "$D" != "$B" ] && [ "$D" != "$CC" ] \
    && ok 13 "D is new ($D)" || bad 13 "D = '$D'"
stop_all

echo
echo "passed $PASS, failed $FAIL"
[ "$FAIL" -eq 0 ]
