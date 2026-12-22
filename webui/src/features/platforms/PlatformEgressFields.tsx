import type { UseFormReturn } from "react-hook-form";
import { useMutation, useQuery } from "@tanstack/react-query";
import { Button } from "../../components/ui/Button";
import { Input } from "../../components/ui/Input";
import { Switch } from "../../components/ui/Switch";
import { useI18n } from "../../i18n";
import { apiRequest } from "../../lib/api-client";
import { egressIntelConfigQuery } from "./api";
import type { PlatformFormValues } from "./formModel";

export function PlatformEgressFields({ form, prefix }: { form: UseFormReturn<PlatformFormValues>; prefix: string }) {
  const { t } = useI18n();
  const { data } = useQuery(egressIntelConfigQuery);
  const scoreError = form.formState.errors.max_risk_score?.message;
  const sources = useQuery({
    queryKey: ["public-egress-sources"],
    queryFn: () => apiRequest<Array<{source: string; state: string; ipv4: boolean; ipv6: boolean; update_failed?: boolean; update_failure_kind?: string}> | null>("/api/v1/egress-intel/sources"),
    refetchInterval: 60_000,
  });
  const preview = useMutation({
    mutationFn: () => {
      const fields = form.getValues();
      const split = (value?: string) => (value ?? "").split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
      return apiRequest<{ total: number }>("/api/v1/platforms/preview-filter?limit=1", {
        method: "POST",
        body: { platform_spec: {
          regex_filters: split(fields.regex_filters_text),
          region_filters: split(fields.region_filters_text).map((value) => value.toLowerCase()),
          egress_filter: {
            residential_only: fields.residential_only ?? false,
            residential_candidate: fields.residential_candidate ?? false,
            public_lists_clear: fields.public_lists_clear ?? false,
            max_risk_score: fields.max_risk_score?.trim() ? Number(fields.max_risk_score) : null,
          },
        } },
      });
    },
  });
  return (
    <>
      <div className="field-group">
        <label className="field-label" htmlFor={`${prefix}-candidate`}>{t("家宽候选（公开数据）")}</label>
        <Switch id={`${prefix}-candidate`} {...form.register("residential_candidate")} />
      </div>
      <div className="field-group">
        <label className="field-label" htmlFor={`${prefix}-public-lists`}>{t("公开名单未命中")}</label>
        <Switch id={`${prefix}-public-lists`} {...form.register("public_lists_clear")} />
        <p className="muted">{t("本地低风险初筛使用公开名单和出口复测，无需 IPQS 密钥。")}</p>
        {sources.data?.length ? <p className="muted">{sources.data.map((source) => (
          `${source.source}: ${t(source.state === "ready" ? "有效" : source.state === "expired" ? "已过期" : "未加载")}${source.state === "ready" ? ` (${[source.ipv4 && "IPv4", source.ipv6 && "IPv6"].filter(Boolean).join("/")})` : ""}`
        )).join(" · ")}</p> : null}
        {sources.data?.filter((source) => source.update_failed).map((source) => (
          <p key={source.source} className="muted">
            {source.source} · {t("更新失败")} · {t(({
              checksum: "校验不符", download: "下载异常", format: "格式异常", stale: "源数据过旧", storage: "缓存写入异常",
            } as Record<string, string>)[source.update_failure_kind ?? ""] ?? "未提供")}
          </p>
        ))}
      </div>
      <div className="field-group">
        <label className="field-label" htmlFor={`${prefix}-residential`}>{t("仅使用家宽出口")}</label>
        <Switch id={`${prefix}-residential`} {...form.register("residential_only")} />
      </div>
      <div className="field-group">
        <Button type="button" variant="secondary" size="sm" disabled={preview.isPending}
          onClick={async () => { if (await form.trigger("max_risk_score")) preview.mutate(); }}>
          {t("预览匹配节点")}
        </Button>
        <p className="muted" aria-live="polite">
          {preview.isError ? t("预览失败，请检查筛选规则。") : preview.data ? t("预览时有 {{count}} 个节点符合筛选条件。", { count: preview.data.total }) : ""}
        </p>
      </div>
      <div className="field-group">
        <label className="field-label" htmlFor={`${prefix}-score`}>{t("最高风险分（不含）")}</label>
        <Input id={`${prefix}-score`} type="number" min="0" max="100" step="any" placeholder={t("留空表示不限")} {...form.register("max_risk_score")} />
        {scoreError && <p className="field-error">{t(scoreError)}</p>}
        {data && !data.egress_intel_configured && (
          <p className="muted">{t("IPQS 住宅类型和风险分需要配置密钥。")}</p>
        )}
      </div>
    </>
  );
}
