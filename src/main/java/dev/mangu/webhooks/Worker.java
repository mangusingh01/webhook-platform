package dev.mangu.webhooks;

import java.net.URI;
import java.net.http.*;
import java.time.*;
import java.util.concurrent.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import jakarta.annotation.PreDestroy;

@Component
public class Worker {
    private static final Logger log=LoggerFactory.getLogger(Worker.class);
    private final Store store;
    private final Settings cfg;
    private final Semaphore slots;
    private final ExecutorService executor=Executors.newVirtualThreadPerTaskExecutor();
    private final HttpClient client;
    public Worker(Store store, Settings cfg) {
        this.store=store; this.cfg=cfg;
        if (cfg.concurrency<1 || cfg.timeoutMs<1 || cfg.leaseMs<cfg.timeoutMs*2L || cfg.maxAttempts<1
            || cfg.baseBackoffMs<2 || cfg.maxBackoffMs<cfg.baseBackoffMs || cfg.backlogLimit<1)
            throw new IllegalArgumentException("Invalid worker settings; lease must be at least twice HTTP timeout");
        slots=new Semaphore(cfg.concurrency);
        client=HttpClient.newBuilder().connectTimeout(Duration.ofMillis(cfg.timeoutMs)).followRedirects(HttpClient.Redirect.NEVER).build();
    }
    @Scheduled(fixedDelay=20)
    public void tick() {
        if (!cfg.workerEnabled) return;
        for (int i=0;i<cfg.concurrency && slots.tryAcquire();i++) {
            try {
                var claim=store.claim();
                if (claim==null) { slots.release(); break; }
                executor.submit(() -> {
                    try { deliver(claim); }
                    catch (Exception e) { log.warn("Delivery {} interrupted; lease will recover: {}",claim.deliveryId(),e.toString()); }
                    finally { slots.release(); }
                });
            } catch (Exception e) { slots.release(); log.warn("Claim failed: {}",e.toString()); break; }
        }
    }
    void deliver(Store.Claim c) {
        Integer status=null; String error=null;
        try {
            long timestamp=Instant.now().getEpochSecond();
            String signature="v1="+Signing.sign(c.secret(),timestamp,c.eventId(),c.payload());
            if (c.previousSecret()!=null) signature+=",v1="+Signing.sign(c.previousSecret(),timestamp,c.eventId(),c.payload());
            var request=HttpRequest.newBuilder(URI.create(c.endpoint()))
                .timeout(Duration.ofMillis(cfg.timeoutMs)).header("Content-Type","application/json")
                .header("Webhook-Id",c.eventId().toString()).header("Webhook-Attempt",c.token().toString())
                .header("Webhook-Timestamp",Long.toString(timestamp)).header("Webhook-Signature",signature)
                .POST(HttpRequest.BodyPublishers.ofString(c.payload())).build();
            // Complete on headers and close the body: unbounded/slow response bodies cannot occupy slots.
            var response=client.send(request,HttpResponse.BodyHandlers.ofInputStream());
            status=response.statusCode(); response.body().close();
        } catch (Exception e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            error=e.getClass().getSimpleName();
        }
        store.finish(c,status,error);
    }
    @PreDestroy
    void close() { executor.shutdownNow(); client.close(); }
}
