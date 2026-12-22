package io.kafka.idempotentconsumer.config;
import java.util.List;
public record StrategyMatrixReport(List<PerClusterStrategyConfiguration> perClusterStrategies, List<String> warnings) {
    public String toLogLine() {
        StringBuilder builder = new StringBuilder("Effective per-cluster strategy matrix: ");
        for (PerClusterStrategyConfiguration s : perClusterStrategies) {
            builder.append("[").append(s.clusterAlias()).append(" bootstrap=").append(s.bootstrapServers())
              .append(" keyStrategy=").append(s.idempotencyKeyStrategyName()).append(" retention=").append(s.claimRetentionDuration())
              .append(" table=").append(s.claimTableName()).append(" tableMode=").append(s.tableSharingMode()).append("] ");
        }
        if (!warnings.isEmpty()) builder.append("WARNINGS: ").append(String.join("; ", warnings));
        return builder.toString().trim();
    }
}
