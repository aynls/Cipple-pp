# BufferReader 与 BufferWriter 的交互

`BufferWriter` 与 `BufferReader` 是一对对称的编解码器，共同定义 Cipple++ 消息字段的字节布局。二者不互相引用，唯一的契约是字节缓冲：

- **写侧**：`BufferWriter` 把字段按序追加到内部 `std::vector<std::uint8_t>`，通过 `bytes()` 交出只读引用。
- **读侧**：`BufferReader` 以 `std::span<const std::uint8_t>` 借用这些字节，按相同顺序解码；它不持有输入所有权。

典型交接一行完成：

```cpp
BufferWriter writer;
// ... writer.write_*() 编码 ...
BufferReader reader{writer.bytes()}; // 写侧产物 → 读侧视图
// ... reader.read_*() 解码 ...
```

`reader` 及其 `read_bytes()`、`read_fixed<N>()` 返回的视图都引用原缓冲。一旦 writer 被清空、继续写入或销毁，或输入字节以其他方式失效，这些视图都不能再使用。

## 线格式契约

| 字段类型 | 编码 | 解码 |
|-----------------------|-----------------------------------------------|--------------------------------------------|
| `u8` | `write_u8` 原样追加 | `read_u8` 取下一字节 |
| `u32` / `u64` | `write_u32/u64` 大端序逐字节写出 | `read_u32/u64` 移位重组 |
| `i32` / `i64` | `bit_cast` 为同宽度无符号值后走同一路径 | 对称 `bit_cast` 还原，位级精确 |
| 布尔值 | `write_bool` 写单字节 0 或 1 | `read_bool` 仅在字节为 1 时返回真；其他值为假 |
| 字符串 | `write_string`：`u64` 长度前缀 + 原始字节 | `read_string` 先读长度，校验剩余后复制为 `std::string` |
| 定长裸字节（如 UUID） | `write_bytes` 追加，无长度前缀 | `read_bytes(n)` 或 `read_fixed<N>()` 返回零拷贝视图 |

字符串长度按字节计。线格式不校验 UTF-8，也不追加 NUL；是否把字符串解释为文本由上层协议决定。

**解码必须严格按编码时的字段顺序调用对应 `read_*`**。reader 内部只有单调前进的 `_pos` 游标，格式没有自描述信息。`BufferReader` 本身不拒绝多余字节；调用者可用 `remaining()` 检查边界，`decode_message()` 对帧体尾部的多余字节会报错。

## patch_u32：帧长度回填

帧编码先写入四字节长度占位，编码变长帧体后，用 `patch_u32(pos, size)` 回填实际长度，避免预先计算长度。`pos` 是已写入缓冲中的字节偏移，回填以大端序覆盖其后四字节；越界抛 `std::out_of_range`。

线上帧长度按正值 `i32` 解释。`encode_frame()` 在回填前检查帧体长度和上限，因此 `patch_u32` 只负责写字节，不承担帧合法性检查。reader 在帧边界先读取长度，再按长度取出帧体。

## 不对称之处

- **错误模型**：writer 只做追加和回填，除分配失败外，明确的参数错误是 `patch_u32` 越界；reader 是防御方，每个 `read_*` 经 `require(n)` 检查剩余字节，数据不足即抛 `std::out_of_range`。
- **所有权**：writer 拥有字节；reader 借用 `span` 视图，可叠加在 writer 的缓冲或任何外部字节存储之上。
- **边界意识**：writer 不知道消息或帧边界；是否清空、复用或提交缓冲由调用者决定。reader 也不知道字段含义，只保证按请求长度安全读取。
