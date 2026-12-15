param([string]$Via = "kafka-1")
. "$PSScriptRoot\_common.ps1"
# Prints the leader broker id of every 'orders' partition compactly, e.g. "p0->3 p1->1 p2->2".
# Pass -Via kafka-2 if kafka-1 is the broker you stopped.
$leaders = docker exec $Via /opt/kafka/bin/kafka-topics.sh --bootstrap-server $script:InternalBootstrap --describe --topic orders 2>$null |
    ForEach-Object { if ($_ -match 'Partition: (\d+)\s+Leader: (\S+)') { "p$($Matches[1])->$($Matches[2])" } }
$leaders -join " "
