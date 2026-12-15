param(
    [Parameter(Mandatory)][ValidateSet("stop", "start")][string]$Action,
    [Parameter(Mandatory)][ValidateRange(1, 3)][int]$Broker
)
. "$PSScriptRoot\_common.ps1"
# Stops/starts one broker container to simulate a failure and recovery.
docker $Action "kafka-$Broker"
