param([string]$Group = "payments")
. "$PSScriptRoot\_common.ps1"
# LAG = LOG-END-OFFSET - CURRENT-OFFSET per partition. Works whether or not consumers are running.
Invoke-Kafka kafka-consumer-groups.sh @("--describe", "--group", $Group)
