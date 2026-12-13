$ErrorActionPreference = "Stop"

$topics = [ordered]@{
    "upi_txn"          = 6
    "app_event"        = 6
    "fraud_decisions"  = 6
    "fraud_alerts"     = 3
    "dead_letter"      = 3
    "analyst_feedback" = 3
}

foreach ($topic in $topics.GetEnumerator()) {

    Write-Host "Creating topic: $($topic.Key)"

    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server kafka:29092 `
        --create `
        --if-not-exists `
        --topic $topic.Key `
        --partitions $topic.Value `
        --replication-factor 1 `
        --config retention.ms=86400000 `
        --config cleanup.policy=delete

    if ($LASTEXITCODE -ne 0) {
        throw "Failed to create topic: $($topic.Key)"
    }
}

Write-Host "All Kafka topics created successfully."
