import type {
  PlatformAllocationPolicy,
  PlatformEmptyAccountBehavior,
  PlatformMissAction,
} from "./types";

export const allocationPolicies = [
  "BALANCED",
  "PREFER_LOW_LATENCY",
  "PREFER_IDLE_IP",
  "PREFER_UNUSED_IP",
  "ROUND_ROBIN_IP",
  "RANDOM_IP",
  "LEAST_CONNECTIONS",
] as const;

export const missActions: PlatformMissAction[] = ["TREAT_AS_EMPTY", "REJECT"];

export const emptyAccountBehaviors: PlatformEmptyAccountBehavior[] = [
  "RANDOM",
  "FIXED_HEADER",
  "ACCOUNT_HEADER_RULE",
];

export const allocationPolicyLabel: Record<PlatformAllocationPolicy, string> = {
  BALANCED: "均衡",
  PREFER_LOW_LATENCY: "优先低延迟",
  PREFER_IDLE_IP: "优先空闲出口 IP",
  PREFER_UNUSED_IP: "优先未分配出口 IP",
  ROUND_ROBIN_IP: "出口 IP 轮询",
  RANDOM_IP: "随机出口 IP",
  LEAST_CONNECTIONS: "优先最少连接",
};

export const allocationPolicyHint: Record<PlatformAllocationPolicy, string> = {
  BALANCED: "比较两个候选节点的延迟和出口租约数。",
  PREFER_LOW_LATENCY: "优先选择延迟较低的节点。",
  PREFER_IDLE_IP: "在两个候选节点中选择出口租约较少的一个，不保证用到空闲 IP。",
  PREFER_UNUSED_IP: "新分配优先选择零租约出口；全部占用后选租约最少的出口，不保证独占。",
  ROUND_ROBIN_IP: "按独立出口 IP 依次分配。命中有效租约时不轮换。",
  RANDOM_IP: "每个合格出口 IP 的分配概率相同，可能连续重复。有效租约不变。",
  LEAST_CONNECTIONS: "新分配选择活跃代理请求与隧道总数最少的出口，不按 TCP 套接字数计算。",
};

export const missActionLabel: Record<PlatformMissAction, string> = {
  TREAT_AS_EMPTY: "按空账号处理",
  REJECT: "拒绝代理请求",
};

export const emptyAccountBehaviorLabel: Record<PlatformEmptyAccountBehavior, string> = {
  RANDOM: "随机路由",
  FIXED_HEADER: "提取指定请求头作为 Account",
  ACCOUNT_HEADER_RULE: "按照全局请求头规则提取 Account",
};
