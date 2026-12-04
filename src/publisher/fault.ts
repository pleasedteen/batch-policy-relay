/**
 * 故障夹具（仅验证/演练用）：
 *  1. arm({ crashAfterSpecChannel }) 后，调度器对该通道的规格切换一旦在转发端生效
 *     （HTTP 响应已回来、本地记账尚未完成），进程立即 exit(42)，确定性制造
 *     “转发端已生效、发布端还没记完就重启”的崩溃窗口。
 *  2. arm({ holdAfterBatchId }) 后，调度器每完成一个批次就停在该批次之后，
 *     同组后续批次（例如排队中的回退）确定性地保持未启动/未物化，直到 reset。
 *
 * 纯内存态：进程重启即自动解除，不会污染 SQLite。
 */
export interface FaultConfig {
  crashAfterSpecChannel: string | null;
  holdAfterBatchId: number | null;
}

class FaultState {
  private cfg: FaultConfig = { crashAfterSpecChannel: null, holdAfterBatchId: null };

  arm(cfg: Partial<FaultConfig>): FaultConfig {
    // 只合并显式给出的字段：HTTP 路由的 null 默认值不得清掉另一项夹具
    if (cfg.crashAfterSpecChannel !== undefined) {
      this.cfg.crashAfterSpecChannel = cfg.crashAfterSpecChannel;
    }
    if (cfg.holdAfterBatchId !== undefined) {
      this.cfg.holdAfterBatchId = cfg.holdAfterBatchId;
    }
    return { ...this.cfg };
  }

  reset(): FaultConfig {
    this.cfg = { crashAfterSpecChannel: null, holdAfterBatchId: null };
    return { ...this.cfg };
  }

  get(): FaultConfig {
    return { ...this.cfg };
  }

  /**
   * 转发端切换已生效后调用。命中通道则硬退出（绕过 shutdown 钩子，
   * 保证 WAL 里没有任何本次记账痕迹，完整模拟最坏崩溃窗口）。
   */
  afterSpecAcked(channel: string): void {
    if (this.cfg.crashAfterSpecChannel && this.cfg.crashAfterSpecChannel === channel) {
      process.stderr.write(
        `[fault] crash injected: forwarder spec switch for ${channel} already effective, ` +
          'publisher bookkeeping not yet persisted; exiting 42\n',
      );
      process.exit(42);
    }
  }
}

export const faultState = new FaultState();
