# Shared helper: runs a Kafka CLI tool inside the kafka-1 container (no local Kafka install needed).
# Dot-source it:  . "$PSScriptRoot\_common.ps1"
$dockerBin = "C:\Program Files\Docker\Docker\resources\bin"
if ((Test-Path $dockerBin) -and ($env:Path -notlike "*$dockerBin*")) { $env:Path += ";$dockerBin" }

# Inside the docker network the brokers listen on the INTERNAL listener (port 19092).
$script:InternalBootstrap = "kafka-1:19092,kafka-2:19092,kafka-3:19092"

function Invoke-Kafka {
    param([string]$Tool, [string[]]$ToolArgs, [string]$Container = "kafka-1")
    docker exec $Container "/opt/kafka/bin/$Tool" --bootstrap-server $script:InternalBootstrap @ToolArgs
}
