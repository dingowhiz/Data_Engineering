# Simple Kafka Data Flow Monitor
Write-Host "=== Kafka Data Flow Monitor ===" -ForegroundColor Green

while ($true) {
    $sourceResult = docker exec broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic sales-usd 2>$null
    $sinkResult = docker exec broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic sales-euros 2>$null
    
    if ($sourceResult -match ":(\d+)$") { $sourceCount = $matches[1] } else { $sourceCount = "0" }
    if ($sinkResult -match ":(\d+)$") { $sinkCount = $matches[1] } else { $sinkCount = "0" }
    
    Clear-Host
    Write-Host "=== Kafka Data Flow Monitor ===" -ForegroundColor Green
    Write-Host "Timestamp: $(Get-Date)" -ForegroundColor Cyan
    Write-Host ""
    Write-Host "Source (sales-usd):   $sourceCount messages" -ForegroundColor Yellow
    Write-Host "Sink (sales-euros):   $sinkCount messages" -ForegroundColor Yellow
    Write-Host ""
    
    if ([int]$sinkCount -gt 0) {
        Write-Host "✅ DATA FLOW DETECTED!" -ForegroundColor Green
    } else {
        Write-Host "⚠️  NO DATA FLOW - Sink topic is empty" -ForegroundColor Red
    }
    
    Write-Host ""
    Write-Host "Press Ctrl+C to stop..."
    Start-Sleep -Seconds 3
}
