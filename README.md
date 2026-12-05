# yk-tako-mem

记忆独立产品：对齐 mem0 自托管 REST 协议的记忆服务（方案里简称 tm），加上一个模型配置模块。方案与真源在 yk-tako 仓库的 `doc/109-记忆独立产品与模型配置.md`；本仓库只放代码。

## 里面有什么

| 目录 | 是什么 |
|---|---|
| `memory/` | 记忆内核。tako 在进程内直接链它；tm 服务链同一份 |
| `modelconfig/` | 模型配置模块：三格（agent／记忆抽取／embedding）× 三级（用户／组织／实例） |
| `calllog/` | 模型调用日志 |

以上目录随第一包施工进入，现在只有骨架。

## 与 yk-tako 的关系

yk-tako 以 git 子仓库引入本仓库，并在自己的 go.mod 里写两行：

```
require github.com/Ykworm/yk-tako-mem v0.0.0
replace github.com/Ykworm/yk-tako-mem => ./third_party/yk-tako-mem
```

## 测试

```bash
go test ./...
go vet ./...
```
