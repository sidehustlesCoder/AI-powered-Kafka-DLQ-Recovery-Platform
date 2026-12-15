. "$PSScriptRoot\_common.ps1"
# Shows Leader / Replicas / Isr for both topics.
Invoke-Kafka kafka-topics.sh @("--describe", "--topic", "orders")
Invoke-Kafka kafka-topics.sh @("--describe", "--topic", "orders.dlq")
