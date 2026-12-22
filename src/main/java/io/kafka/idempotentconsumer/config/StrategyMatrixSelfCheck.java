package io.kafka.idempotentconsumer.config;
import java.util.*;
public class StrategyMatrixSelfCheck {
    public StrategyMatrixReport buildReport(List<PerClusterStrategyConfiguration> configurations) {
        List<String> warnings = new ArrayList<>();
        Set<String> keyStrategies = new HashSet<>(); Set<TableSharingMode> modes = new HashSet<>(); Set<String> tables = new HashSet<>();
        for (PerClusterStrategyConfiguration c : configurations) { keyStrategies.add(c.idempotencyKeyStrategyName()); modes.add(c.tableSharingMode()); tables.add(c.claimTableName()); }
        if (keyStrategies.size() > 1) warnings.add("Asymmetric idempotency key strategies across clusters: " + keyStrategies + " - the same logical event must produce the same key on every cluster or deduplication will not work across clusters");
        if (modes.size() > 1) warnings.add("Asymmetric table sharing modes across clusters: " + modes);
        boolean anyShared = modes.contains(TableSharingMode.SHARED_TABLE);
        if (anyShared && tables.size() > 1) warnings.add("SHARED_TABLE mode configured but clusters use different claim tables " + tables + " - a shared table requires one identical table name");
        boolean anySeparate = modes.contains(TableSharingMode.SEPARATE_TABLES);
        if (anySeparate && tables.size() == 1 && configurations.size() > 1) warnings.add("SEPARATE_TABLES mode configured but clusters share one claim table name - separate tables require distinct table names per cluster");
        StrategyMatrixReport report = new StrategyMatrixReport(List.copyOf(configurations), List.copyOf(warnings));
        System.out.println(report.toLogLine());
        org.slf4j.LoggerFactory.getLogger(StrategyMatrixSelfCheck.class).info(report.toLogLine());
        return report;
    }
}
