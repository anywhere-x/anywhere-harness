---
id: secret-output-redaction
title: Values declared encrypted are uniformly redacted when returned through tools
proves: [CF-29, CF-28, CF-07]
edge: [地基：命令把声明加密的环境变量原样打印（`echo $TOKEN`）, 地基：加密值横跨实时输出或日志流的两个分段, 地基：一个加密值是另一个的前缀, 地基：配置只声明字面值（未封存）或没有加密值, 地基：后台进程打印加密值后结束]
---

# Values declared encrypted are uniformly redacted when returned through tools

English | [中文](secret-output-redaction.zh.md)

## Given

The product declares a script environment `exec.env` for a device, in which one variable is declared encrypted with `$enc`; the engine is deployed with a master key ring, and the value is sealed as `$secret` after the boundary. The same configuration also has an ordinary literal-value variable. Session permissions allow command execution.

## When

1. The agent starts a command on that device; the command prints the encrypted variable verbatim (`echo`) and prints the literal-value variable at the same time.
2. The command produces live output segment by segment while running, and the encrypted value happens to straddle two output segments.
3. Another command moves to the background, prints the encrypted value and exits; the engine determines the outcome and delivers a notice; the product reads that log in streaming through the process-log entry.
4. Constructed separately: one encrypted value is a prefix of another; the configuration contains only literal values and no encrypted value at all.

## Then

- The command's device process gets the real value of the encrypted variable; but in the tool-result body, the live output, the journal, the model context and the public read surface, that value is uniformly `[redacted]`, while the literal-value variable is kept as-is.
- The live output and the log stream never display half a key: a value straddling segments is replaced as a whole once it has fully arrived.
- In the log summary of the background-outcome notice and in the product's process-log stream, that value is `[redacted]`.
- Two encrypted values in a prefix relation are replaced as a whole by longest match, and the long value is not torn apart by the short one.
- With no encrypted value declared, redaction is a zero-cost pass-through and ordinary text is kept verbatim.
- A key's plaintext is unsealed temporarily only within the redactor's lifetime, landing in no log and entering no journal; the same effective configuration version is unsealed only once within a Run.

## Glossary

- **Script environment**: the in-session device environment declared by `devices.list[].exec.env` (CF-28).
- **Sealed envelope**: a master-key-encrypted inline `$secret` value (CF-07).
- **Tool-return boundary**: the unified exit through which text handed back by a tool passes before entering the journal, the views and the model context (CF-29).
