#!/bin/sh
# Runs inside the container (bin/contained): inner.sh COMMAND ARGS...
# Runs COMMAND, samples the cgroup's anon bytes each second, and once COMMAND exits prints one
# tab-separated line to stderr, prefixed `contained:`, and appends it to $PR_MEMREPORT if set:
#   start (UTC), seconds, exit, anon max, memory.peak, oom_kill, CPU-seconds, command
# - anon max is what the processes held, sampled, so a lower bound. memory.peak adds page cache,
#   so a run that reads more than the limit takes it to the limit.
# - oom_kill counts the container's OOM kills; an OOM-killed COMMAND exits 137.
# - CPU-seconds are the container's (cpu.stat's usage_usec); over the seconds, the cores kept busy.
# SIGTERM and SIGINT are passed on to COMMAND, and the line is written once it exits.
cg=/sys/fs/cgroup
t0=$(date +%s%N)
start=$(date -u +%FT%TZ)
echo 0 > /tmp/anon
"$@" &
pid=$!
trap 'kill -TERM $pid 2>/dev/null' TERM INT
( amax=0
  while :; do
    a=$(awk '$1=="anon"{print $2}' $cg/memory.stat)
    [ "$a" -gt "$amax" ] && amax=$a && echo "$amax" > /tmp/anon
    sleep 1
  done ) &
sampler=$!
while :; do wait $pid; rc=$?; kill -0 $pid 2>/dev/null || break; done
kill $sampler 2>/dev/null
read -r amax < /tmp/anon || amax=0
secs=$(( ($(date +%s%N) - t0) / 1000000 ))
secs=$(( secs / 1000 )).$(printf %03d $(( secs % 1000 )))
peak=$(cat $cg/memory.peak 2>/dev/null || echo '?')
oom=$(awk '$1=="oom_kill"{print $2}' $cg/memory.events)
cpu=$(awk '$1=="usage_usec"{printf "%.3f", $2 / 1e6}' $cg/cpu.stat 2>/dev/null)
line=$(printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s' "$start" "$secs" "$rc" "$amax" "$peak" "$oom" "${cpu:-?}" "$*")
printf 'contained:\t%s\n' "$line" >&2
[ -n "$PR_MEMREPORT" ] && printf '%s\n' "$line" >> "$PR_MEMREPORT"
exit "$rc"
