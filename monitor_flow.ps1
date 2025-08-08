# PowerShell script to monitor data flow from source to sink topics
Write-Host "=== Kafka Data Flow Monitor ===" -ForegroundColor Green
Write-Host ""

# Function to get message count for a topic
function Get-TopicMessageCount {
    param($topicName)
    $result = docker exec broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic $topicName 2>$null
    if ($result -match ":(\d+)$") {
        return $matches[1]
    }
    return "0"
}

# Function to get latest message from topic
function Get-LatestMessage {
    param($topicName)
    $result = docker exec broker kafka-console-consumer --bootstrap-server localhost:9092 --topic $topicName --max-messages 1 --timeout-ms 2000 2>$null
    return $result
}

Write-Host "Checking topic message counts..." -ForegroundColor Yellow

while ($true) {
    $sourceCount = Get-TopicMessageCount "sales-usd"
    $sinkCount = Get-TopicMessageCount "sales-euros"
    
    Clear-Host
    Write-Host "=== Kafka Data Flow Monitor ===" -ForegroundColor Green
    Write-Host "Timestamp: $(Get-Date)" -ForegroundColor Cyan
    Write-Host ""
    Write-Host "📊 MESSAGE COUNTS:" -ForegroundColor Yellow
    Write-Host "  Source (sales-usd):   $sourceCount messages" -ForegroundColor White
    Write-Host "  Sink (sales-euros):   $sinkCount messages" -ForegroundColor White
    Write-Host ""
    
    if ([int]$sinkCount -gt 0) {
        Write-Host "✅ DATA FLOW DETECTED!" -ForegroundColor Green
        Write-Host "Data is flowing from source to sink topic" -ForegroundColor Green
    } else {
        Write-Host "⚠️  NO DATA FLOW DETECTED" -ForegroundColor Red
        Write-Host "Sink topic is empty - check your processor" -ForegroundColor Red
    }
    
    Write-Host ""
    Write-Host "Press Ctrl+C to stop monitoring..." -ForegroundColor Gray
    Start-Sleep -Seconds 3
}
