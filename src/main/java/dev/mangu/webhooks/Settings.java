package dev.mangu.webhooks;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Component
@ConfigurationProperties(prefix="platform")
public class Settings {
    public String adminKey;
    public String allowedHosts;
    public boolean workerEnabled;
    public int concurrency, timeoutMs, leaseMs, maxAttempts, baseBackoffMs, maxBackoffMs, backlogLimit;
    public void setAdminKey(String v) { adminKey=v; }
    public void setAllowedHosts(String v) { allowedHosts=v; }
    public void setWorkerEnabled(boolean v) { workerEnabled=v; }
    public void setConcurrency(int v) { concurrency=v; }
    public void setTimeoutMs(int v) { timeoutMs=v; }
    public void setLeaseMs(int v) { leaseMs=v; }
    public void setMaxAttempts(int v) { maxAttempts=v; }
    public void setBaseBackoffMs(int v) { baseBackoffMs=v; }
    public void setMaxBackoffMs(int v) { maxBackoffMs=v; }
    public void setBacklogLimit(int v) { backlogLimit=v; }
}
