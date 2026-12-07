# 补丁包说明：让 UDP 接收缓冲区按套接字生效

上游基线：`MF-B/tgoskits` 的 `ee5248cdfa71cd0592d79fcd0d8fb7f2f6938958`

## 一、包里有什么

| 文件 | 内容 |
|---|---|
| `0001-test-...patch` | 宿主测试脚手架 + 4 个复现/回归用例（`cfg(test)`+`host-test`，不影响产品编译） |
| `0002-fix-...patch` | `SO_RCVBUF` 真正生效（`consts.rs` / `udp.rs`），含非 PEEK 读取零拷贝 |
| `ax-net-so-rcvbuf.diff` | 两个提交合并后的同一改动，仅用于速览，不需要应用 |
| `README.md` | 本文件 |

整体改动：`net/ax-net/src/consts.rs`、`net/ax-net/src/lib.rs`、`net/ax-net/src/udp.rs`，
共 `+519 / -68`，产品代码只动 `ax-net`，`os/StarryOS` 与 syscall 层无改动。

## 二、怎么打

```sh
git clone <tgoskits> && cd tgoskits
git checkout ee5248cdfa71cd0592d79fcd0d8fb7f2f6938958
git am /path/to/patches/000*.patch
```

两个补丁按顺序应用：`0001` 加测试脚手架与 4 个用例，`0002` 实现修复。
`git am` 保留原提交信息与作者，打完可直接 `git log` 查看。

## 三、怎么验证

```sh
# 1. 新增用例：段1~段4，改前 4 个失败，改后 4 个通过
cargo test --locked -p ax-net --features host-test --lib rcvbuf_tests \
      -- --nocapture --test-threads=1

# 2. 全量宿主单测：应 173 passed, 0 failed
cargo test --locked -p ax-net --features host-test --lib
```

改后预期输出（与 `linux_udp_baseline_result.txt` 逐项一致）：

```
  A 申请   8192 B -> 读回  16384 B (×2.00)
  B 申请 131072 B -> 读回 262144 B (×2.00)
  A(8 KiB 档)  : 实收   8 包 (  8192 B) | 序号 Some(0)..Some(7) | 递增 YES | 原内容 YES
  B(128 KiB 档): 实收 100 包 (102400 B) | 序号 Some(0)..Some(99) | 递增 YES | 原内容 YES
  缩容后读老报文: 实收 100 包 (102400 B) | 序号 Some(0)..Some(99) | 递增 YES | 原内容 YES
  重发后       : 实收   8 包 (  8192 B) | 序号 Some(0)..Some(7) | 递增 YES | 原内容 YES
  申请 1048576 B -> 读回  425984 B (2 × rmem_max) | 申请       1 B -> 读回    2304 B (下限)
```

## 四、补丁是怎么生成的

```sh
cd tgoskits
git format-patch ee5248cdf..HEAD -o ../patches --no-signature     # 两个提交
git diff ee5248cdf..HEAD > ../patches/ax-net-so-rcvbuf.diff       # 合并版
```

已验证：在干净的基线工作树上 `git am 000*.patch` 应用无冲突，打完后工作树与实现分支完全一致。
