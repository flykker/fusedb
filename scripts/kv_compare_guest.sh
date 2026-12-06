#!/bin/busybox sh
# Firecracker guest init. The inherited rootfs supplies busybox, members.conf,
# the FuseDB binary and its libraries; the runner also installs etcd.
set -eu
B=/bin/busybox
export PATH=/bin:/usr/bin

if [ ! -b /dev/vdb ]; then "$B" mount -t devtmpfs devtmpfs /dev; fi
"$B" mount -t proc proc /proc
"$B" mount -t sysfs sysfs /sys
for argument in $("$B" cat /proc/cmdline); do
    case "$argument" in
        bench.member=*) member=${argument#*=} ;;
        bench.engine=*) engine=${argument#*=} ;;
        bench.tablets=*) tablets=${argument#*=} ;;
        bench.owners=*) owners=${argument#*=} ;;
        bench.checkpoint=*) checkpoint=${argument#*=} ;;
        bench.rpc_workers=*) rpc_workers=${argument#*=} ;;
        bench.kv_cache_blocks=*) kv_cache_blocks=${argument#*=} ;;
        bench.network=*) network=${argument#*=} ;;
        bench.nodes=*) nodes=${argument#*=} ;;
        bench.routes=*) routes=${argument#*=} ;;
        bench.standby=*) standby=${argument#*=} ;;
    esac
done
ip="$network.$((10 + member))"
"$B" ip link set lo up
"$B" ip addr add "$ip/24" dev eth0
"$B" ip link set eth0 up
"$B" mount -o noatime /dev/vdb /data

if [ "$engine" = fuse ] || [ "$engine" = journal ]; then
    if [ ! -d /data/cluster ]; then /bin/fusedb init /data/cluster "$member"; fi
    "$B" cp /members.conf /data/cluster/members.conf
    if [ "$engine" = journal ] && [ "$tablets" -eq 12 ] && [ -f /journal-placement.conf ]; then
        "$B" cp /journal-placement.conf /data/cluster/journal-placement.conf
    fi
    set -- /bin/fusedb serve /data/cluster "$member" --rpc-workers "${rpc_workers:-4}"
    if [ "$member" -le "$owners" ]; then
        first=$(((member - 1) * tablets / owners))
        stop=$((member * tablets / owners))
        step=$((12 / tablets))
        if [ -n "${routes:-}" ]; then
            first=${routes%%,*}
        fi
        set -- "$@" --kv "$ip:50051" "$((100 + first))"
        if [ "$engine" = journal ]; then
            set -- "$@" --kv-quorum-journal --kv-snapshot-entries "$checkpoint"
        else
            set -- "$@" --kv-snapshot-entries "$checkpoint"
            if [ "${kv_cache_blocks:-0}" -ne 0 ]; then
                set -- "$@" --kv-cache-blocks "$kv_cache_blocks"
            fi
        fi
        splits=
        if [ -n "${routes:-}" ]; then
            splits=$(printf '%s\n' "${routes#*,}" | "$B" tr , ' ')
        else
            table=$((first + 1))
            while [ "$table" -lt "$stop" ]; do
                splits="$splits $table"
                table=$((table + 1))
            done
        fi
        for table in $splits; do
            boundary=$(printf 'ab/%02d/' "$((table * step))")
            set -- "$@" --kv-split "$boundary" "$((100 + table))"
        done
        for table in $(printf '%s\n' "${standby:-}" | "$B" tr , ' '); do
            set -- "$@" --kv-standby-tablet "$((100 + table))"
        done
    fi
else
    peers=n1=http://$network.11:2380,n2=http://$network.12:2380,n3=http://$network.13:2380
    if [ "${nodes:-3}" -eq 4 ]; then peers="$peers,n4=http://$network.14:2380"; fi
    set -- /bin/etcd --name "n$member" --data-dir /data/etcd --initial-cluster "$peers" \
        --listen-peer-urls "http://$ip:2380" --initial-advertise-peer-urls "http://$ip:2380" \
        --listen-client-urls "http://$ip:2379" --advertise-client-urls "http://$ip:2379" \
        --listen-metrics-urls "http://$ip:2381" --quota-backend-bytes 2684354560 \
        --auto-compaction-mode revision --auto-compaction-retention 256 \
        --snapshot-count 256 --snapshot-catchup-entries 128 --max-wals 2 --max-snapshots 2 \
        --enable-grpc-gateway=false --unsafe-no-fsync=false --log-level=warn
fi
"$@" &
pid=$!
while "$B" kill -0 "$pid" 2>/dev/null; do
    disk=$("$B" df -k /data | "$B" awk 'NR==2 {print $2, $3, $4}')
    proc=$("$B" awk '/^VmRSS:/ {rss=$2} /^VmHWM:/ {hwm=$2} END {print rss, hwm}' /proc/"$pid"/status)
    cpu=$("$B" awk '{print $14, $15}' /proc/"$pid"/stat)
    read -r ts _ </proc/uptime
    printf 'benchstat %s %s %s %s\n' "$ts" "$disk" "$proc" "$cpu"
    read -r rx </sys/class/net/eth0/statistics/rx_bytes
    read -r tx </sys/class/net/eth0/statistics/tx_bytes
    printf 'benchnet %s %s %s\n' "$ts" "$rx" "$tx"
    "$B" sleep 2
done
wait "$pid"
