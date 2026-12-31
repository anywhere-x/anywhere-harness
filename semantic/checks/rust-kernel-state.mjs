/* 内核无状态门禁（develop-harness 扩展）：K-02——内核不得在调用之间保存任何状态，上下文完全由外部传入。
 *
 * 查的是内核 crate 的源码（packages/engine/crates/engine-core/src 下的 .rs，测试模块之外）：
 *   - 不得有 `static` 项——含 `static mut`、`pub static` / `pub(crate) static`、`extern` 块里的 static；
 *   - 不得有 `thread_local!`。
 * 这两样是 Rust 里跨调用保存进程级或线程级状态的原生手段；`const` 是编译期常量，不算。
 * 注释与字符串字面量先抹成等长空白再查，所以注释里的说明、字符串里的 "static" 都不会误报，行号也保持不变。
 *
 * 故意不查、留给人工核对的：经参数传入的 `RefCell` / `Mutex` 之类（那是调用方的状态，"上下文完全由外部
 * 传入"要读代码才判断得了）；Rust 之外的状态（环境变量、文件）。 */
import { join } from "node:path";
import { allFiles } from "../../.agents/skills/develop-harness/scripts/lib.mjs";

export const proves = ["K-02"];

const core = "packages/engine/crates/engine-core/src/";
const STATIC = /(?:^|[^\w])(?:pub(?:\([^)]*\))?\s+)?(?:unsafe\s+)?static\s+(?:mut\s+)?([A-Za-z_]\w*)\s*:/g;
const THREAD_LOCAL = /\bthread_local\s*!/g;

/* 把注释、字符串和字符字面量抹成等长空白（换行保留，行号不变）：行注释、块注释（可嵌套）、普通与字节
 * 字符串、原始字符串（`r"…"`、`r#"…"#` 等）、字符字面量。生命周期标注 `'a` 不是字符字面量，不抹。
 * 有未闭合的字面量或注释时返回 null，由调用方报"无法扫描"，而不是当成零命中。 */
function blank(source) {
  let out = "";
  let index = 0;
  const blankRange = (stop) => source.slice(index, stop).replace(/[^\n]/g, " ");
  while (index < source.length) {
    const char = source[index];
    if (char === "/" && source[index + 1] === "/") {
      const end = source.indexOf("\n", index);
      const stop = end === -1 ? source.length : end;
      out += blankRange(stop);
      index = stop;
      continue;
    }
    if (char === "/" && source[index + 1] === "*") {
      let depth = 1;
      let cursor = index + 2;
      while (cursor < source.length && depth > 0) {
        if (source[cursor] === "/" && source[cursor + 1] === "*") { depth += 1; cursor += 2; continue; }
        if (source[cursor] === "*" && source[cursor + 1] === "/") { depth -= 1; cursor += 2; continue; }
        cursor += 1;
      }
      if (depth !== 0) return null;
      out += blankRange(cursor);
      index = cursor;
      continue;
    }
    const raw = source.slice(index).match(/^(?:b?r)(#*)"/);
    if (raw && !/[A-Za-z0-9_]/.test(source[index - 1] ?? "")) {
      const close = source.indexOf(`"${raw[1]}`, index + raw[0].length);
      if (close === -1) return null;
      const stop = close + 1 + raw[1].length;
      out += blankRange(stop);
      index = stop;
      continue;
    }
    if (char === '"' || (char === "b" && source[index + 1] === '"' && !/[A-Za-z0-9_]/.test(source[index - 1] ?? ""))) {
      let cursor = char === "b" ? index + 2 : index + 1;
      while (cursor < source.length) {
        if (source[cursor] === "\\") { cursor += 2; continue; }
        if (source[cursor] === '"') break;
        cursor += 1;
      }
      if (cursor >= source.length) return null;
      out += blankRange(cursor + 1);
      index = cursor + 1;
      continue;
    }
    if (char === "'" && source[index + 1] !== "'" && source[index + 2] === "'" && source[index + 1] !== "\\") {
      out += blankRange(index + 3);
      index += 3;
      continue;
    }
    out += char;
    index += 1;
  }
  return out;
}

/* 内联测试模块（`#[cfg(test)] mod … { … }`）整块抹空：测试里的计数器不是内核的行为。只认与 rust-facilities
 * 相同的两种写法：模块从行首的属性开始，到行首的 `}` 结束。 */
function production(blanked) {
  return blanked.replace(/^#\[cfg\((?:test|all\(test,[^\n]+\))\)\][ \t]*\n(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{[\s\S]*?^\}/gm,
    (block) => block.replace(/[^\n]/g, ""));
}

/* `thread_local! { … }` 的整个块抹空（花括号配对，换行保留）：块内的 `static` 是这条宏调用的一部分，
 * 报一次 `thread_local!` 就够，不再把里面的 static 当第二处。 */
function withoutThreadLocals(blanked) {
  const out = [];
  let index = 0;
  for (const match of blanked.matchAll(/\bthread_local\s*!\s*\{/g)) {
    if (match.index < index) continue;
    let depth = 1;
    let cursor = match.index + match[0].length;
    for (; cursor < blanked.length && depth > 0; cursor++) {
      if (blanked[cursor] === "{") depth += 1;
      else if (blanked[cursor] === "}") depth -= 1;
    }
    const stop = depth === 0 ? cursor : blanked.length;
    out.push(blanked.slice(index, match.index), blanked.slice(match.index, stop).replace(/[^\n]/g, ""));
    index = stop;
  }
  out.push(blanked.slice(index));
  return out.join("");
}

/* 一份源码里的违例：{ line, text }，按行排序；无法扫描（未闭合的注释或字面量）返回 null。 */
export function stateItems(source) {
  const blanked = blank(source);
  if (blanked === null) return null;
  const found = [];
  // Both passes keep every newline where it was, so a line is counted in the text the match came from.
  const lineOf = (text, at) => text.slice(0, at).split("\n").length;
  const withoutLocals = production(withoutThreadLocals(blanked));
  for (const match of withoutLocals.matchAll(STATIC)) {
    // The keyword's own position inside the match, so the line is the declaration's, not the `pub` before it.
    const at = match.index + match[0].search(/\bstatic\b/);
    found.push({ line: lineOf(withoutLocals, at), text: `static ${match[1]}` });
  }
  const code = production(blanked);
  for (const match of code.matchAll(THREAD_LOCAL)) {
    found.push({ line: lineOf(code, match.index), text: "thread_local!" });
  }
  return found.sort((a, b) => a.line - b.line);
}

export default function checkRustKernelState({ root, read, fail }) {
  const files = allFiles(root).filter((path) => path.startsWith(core) && path.endsWith(".rs")).sort();
  if (!files.length) {
    fail("K-02", `${core} 下没有找到内核源码，无法扫描`);
    return;
  }
  let items = 0;
  for (const path of files) {
    const found = stateItems(read(join(root, path)));
    if (found === null) {
      fail("K-02", `${path} 有未闭合的注释或字面量，无法扫描 static / thread_local!`);
      continue;
    }
    for (const { line, text } of found) {
      items += 1;
      fail("K-02", `${path}:${line} 声明了 ${text}：内核不得在调用之间保存状态（K-02）`);
    }
  }
  // A summary is the consistency check's success line; with a finding there is none to give.
  return items ? undefined : `K-02 内核无状态：${files.length} 个源文件，0 处 static / thread_local!`;
}
