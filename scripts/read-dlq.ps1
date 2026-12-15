. "$PSScriptRoot\_common.ps1"
# Prints every DLQ record WITH headers, then exits after 5s of silence.
# Container tools need a reachable broker: use one that is up (default kafka-1).
docker exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh `
    --bootstrap-server $script:InternalBootstrap `
    --topic orders.dlq --from-beginning --timeout-ms 5000 `
    --property print.key=true --property print.partition=true --property print.offset=true `
    --property print.headers=true --property headers.separator=" | "
