# A synthetic STDIO MCP peer for the Windows Local IPC integration test.
#
# It speaks just enough of the protocol for the Device's STDIO owner to
# initialize it and exchange requests. It owns nothing and reaches nothing:
# it reads lines from stdin, answers on stdout, and exits on EOF. It is run
# through PowerShell's `-EncodedCommand`, so it carries no execution-policy
# dependency and needs no quoting of its own.
#
# `$mode` is set by the test before this text is encoded:
#   normal  answer every request that carries an id (the way the Node
#           fixture `mcp/test_server.mjs` does)
#   stall   finish the initialize handshake, acknowledge the PID query, then
#           stop reading: a peer the Device's writer cannot drain into
#
# In every mode one diagnostic is written to stderr first. A real MCP server
# does that on startup (a deprecation notice, a warning); the Device must
# keep it off the protocol stream, or the first frame it reads is not a frame.

$ErrorActionPreference = 'Stop'
[Console]::Error.WriteLine('DeprecationWarning: something in stderr')

function Reply($message, $result) {
    [Console]::Out.WriteLine((@{ jsonrpc = '2.0'; id = $message.id; result = $result } | ConvertTo-Json -Compress -Depth 6))
}

$initialized = $false
while ($null -ne ($line = [Console]::In.ReadLine())) {
    $message = $line | ConvertFrom-Json
    switch -Exact ($message.method) {
        'initialize' {
            Reply $message @{ protocolVersion = '2025-06-18'; serverInfo = @{ name = 'windows-stdio-fixture'; version = '1' }; capabilities = @{ tools = @{} } }
        }
        'notifications/initialized' { $initialized = $true }
        default {
            if ($null -ne $message.id) {
                Reply $message @{ value = $message.params.value; wire_id = $message.id; pid = $PID; initialized = $initialized }
            }
        }
    }
    if ($mode -eq 'stall' -and $message.params.value -eq 'fixture-pid-query') {
        # The harness has the PID and can verify the peer really ran.
        # From here nothing is read: whatever the Device writes next stays
        # in the pipe until the Device gives up on it.
        Start-Sleep -Seconds 120
        exit 0
    }
}
exit 0
