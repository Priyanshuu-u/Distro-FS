go build -o bin/master ./cmd/master
go build -o bin/worker ./cmd/worker
go build -o bin/distro-fs ./cmd/cli

Write-Host "build complete"
